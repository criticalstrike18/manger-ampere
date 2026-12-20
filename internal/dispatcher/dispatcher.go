package dispatcher

import (
	"context"
	"fmt"
	"sync"
	"time"

	"manger-ampere/internal/db"
	"manger-ampere/internal/monitor"
	"manger-ampere/internal/registry"
	"manger-ampere/proto/scraperpb"

	"github.com/google/uuid"
)

type Dispatcher struct {
	store         db.Store
	reg           *registry.Registry
	mon           *monitor.Client
	stopChan      chan struct{}
	mu            sync.Mutex
	updatePending bool
	updateURL     string
	updatedNodes  map[string]bool
	routeXEnabled bool
}

func New(store db.Store, reg *registry.Registry, mon *monitor.Client, routeXEnabled bool) *Dispatcher {
	return &Dispatcher{
		store:         store,
		reg:           reg,
		mon:           mon,
		stopChan:      make(chan struct{}),
		updatedNodes:  make(map[string]bool),
		routeXEnabled: routeXEnabled,
	}
}

// TriggerFleetUpdate activates OTA rollout for connected workers
func (d *Dispatcher) TriggerFleetUpdate(downloadURL string) {
	d.mu.Lock()
	d.updatePending = true
	d.updateURL = downloadURL
	d.updatedNodes = make(map[string]bool)
	d.mu.Unlock()

	d.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Fleet update triggered. Download URL: %s", downloadURL))
	d.reg.TriggerWake()
}

// IsUpdatePending returns whether an OTA rollout is currently in progress
func (d *Dispatcher) IsUpdatePending() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.updatePending
}

func (d *Dispatcher) Start(ctx context.Context) {
	go d.run(ctx)
}

func (d *Dispatcher) Stop() {
	close(d.stopChan)
}

func (d *Dispatcher) run(ctx context.Context) {
	ticker := time.NewTicker(1500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-d.stopChan:
			return
		case <-d.reg.WakeChannel():
			d.dispatchNext(ctx)
		case <-ticker.C:
			d.dispatchNext(ctx)
		}
	}
}

func (d *Dispatcher) dispatchNext(ctx context.Context) {
	total, _, idle := d.reg.Count()

	// Update live stats to monitor-main
	regPending, discPending, inProg, failed, _ := d.store.GetDetailedQueueCounts(ctx)
	topQueue, _ := d.store.GetTopQueueItems(ctx, 10)
	dispStats := d.reg.DispatcherStats(regPending, discPending, inProg, failed, topQueue)
	d.mon.UpdateDispatcherStats(dispStats)

	if dbStats, err := d.store.GetStats(ctx); err == nil {
		d.mon.UpdateDatabaseStats(dbStats)
	}

	// If no workers connected or no idle workers available, don't query DB
	if total == 0 || idle == 0 {
		return
	}

	// 1. Check for Pending OTA System Update
	d.mu.Lock()
	isUpdating := d.updatePending
	updateURL := d.updateURL
	d.mu.Unlock()

	if isUpdating {
		w := d.reg.FindIdleWorker(d.updatedNodes)
		if w != nil {
			d.mu.Lock()
			d.updatedNodes[w.NodeID] = true
			d.mu.Unlock()

			assignment := &scraperpb.TaskAssignment{
				TaskId:       uuid.New().String(),
				SourceCode:   "system_update",
				Target:       updateURL,
				LeaseSeconds: 120,
			}

			if err := w.Stream.Send(assignment); err != nil {
				d.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Failed pushing system_update to worker %s: %v", w.NodeID, err))
			} else {
				d.reg.SetWorkerBusy(w.NodeID, assignment)
				d.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Pushed OTA system_update task to idle worker %s (URL: %s)", w.NodeID, updateURL))
				return
			}
		} else {
			allIDs := d.reg.GetAllNodeIDs()
			allUpdated := true
			d.mu.Lock()
			for _, id := range allIDs {
				if !d.updatedNodes[id] {
					allUpdated = false
					break
				}
			}
			if allUpdated && len(allIDs) > 0 {
				d.updatePending = false
				d.mon.Log(monitor.LogLevelInfo, "All connected workers have received the system_update task. OTA rollout complete.")
			}
			d.mu.Unlock()
		}
	}

	// 2. Identify ineligible sources based on idle worker availability, rest pacing, and platform caps
	ineligibleSources := d.reg.GetIneligibleSources()
	if d.routeXEnabled {
		// When Route-X is active in Manager, remote micro-workers must not lease Twitter tasks
		ineligibleSources = append(ineligibleSources, "twitter_x")
	}

	// Attempt to lease the next ready task
	// 5-minute (300s) lease duration
	leaseDuration := 300 * time.Second

	// Attempt finding an eligible task
	task, err := d.store.LeaseNextTask(ctx, "", ineligibleSources, leaseDuration)
	if err != nil {
		d.mon.Log(monitor.LogLevelError, fmt.Sprintf("Failed leasing next task from queue: %v", err))
		return
	}
	if task == nil {
		// Adaptive Scheduler: If workers are idle and no tasks are ready, dynamically pull Tier-1 fast sources
		if idle > 0 {
			if count, err := d.store.EnqueueAdaptiveSources(ctx, idle); err == nil && count > 0 {
				d.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Adaptive Scheduler: enqueued %d Tier-1 sources for %d idle workers.", count, idle))
				task, _ = d.store.LeaseNextTask(ctx, "", ineligibleSources, leaseDuration)
			}
		}
		if task == nil {
			return // Queue is empty or all ready tasks in cooldown/ineligible
		}
	}

	// Find the best eligible worker whose IP is not in cooldown/block/rest for this source
	worker := d.reg.FindEligibleWorker(task.SourceCode, task.Target)
	if worker == nil {
		// Safety fallback: Release lease back into cooldown
		_ = d.store.CooldownTask(ctx, task.ID, 30*time.Second)
		return
	}

	// Calculate dynamic lease timeout based on items & delay (minimum 300s)
	calculatedSeconds := (task.MaxItems*task.RateDelayMs)/1000 + 45
	if calculatedSeconds < 300 {
		calculatedSeconds = 300
	}

	assignment := &scraperpb.TaskAssignment{
		TaskId:         task.ID.String(),
		SourceCode:     task.SourceCode,
		Vertical:       task.Vertical,
		Target:         task.Target,
		MaxItems:       int32(task.MaxItems),
		LastSeenId:     task.LastSeenID,
		SinceTimestamp: task.SinceTimestamp,
		Etag:           task.ETag,
		LastModified:   task.LastModified,
		RateDelayMs:    int32(task.RateDelayMs),
		LeaseSeconds:   int32(calculatedSeconds),
	}

	// Push task down worker's open stream
	if err := worker.Stream.Send(assignment); err != nil {
		d.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Failed pushing task [%s] to worker %s: %v", task.ID, worker.NodeID, err))
		// Reset task back to READY
		_, _ = d.store.ReapExpiredLeases(ctx)
		return
	}

	// Mark worker as busy and track assigned task
	d.reg.SetWorkerBusy(worker.NodeID, assignment)
	usage := d.reg.GetWorkerPlatformUsage(worker.NodeID, task.SourceCode)
	if usage.HourlyLimit > 0 {
		d.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Pushed task [%s] (%s -> %s) to worker %s (IP: %s | hourly rate: %d/%d)", task.ID, task.SourceCode, task.Target, worker.NodeID, worker.RemoteIP, usage.HourlyCount, usage.HourlyLimit))
	} else {
		d.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Pushed task [%s] (%s -> %s) to worker %s (IP: %s)", task.ID, task.SourceCode, task.Target, worker.NodeID, worker.RemoteIP))
	}
}
