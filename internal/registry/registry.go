package registry

import (
	"fmt"
	"math"
	"net"
	"strings"
	"sync"
	"time"

	"manger-ampere/internal/monitor"
	"manger-ampere/proto/scraperpb"
)

// WorkerSession represents an active connected micro worker
type WorkerSession struct {
	NodeID         string
	RemoteIP       string
	Stream         scraperpb.ScraperService_StreamPipelineServer
	ConnectedAt    time.Time
	CurrentTask    *scraperpb.TaskAssignment
	IsBusy         bool
	TaskAssignedAt time.Time
	LeaseDuration  time.Duration
}

// PlatformRatePolicy defines safe request ceilings and rest intervals for sensitive platforms
type PlatformRatePolicy struct {
	// SafeHourlyCeiling is the maximum safe requests per hour for a single IP before ban risk
	SafeHourlyCeiling int
	// SmallFleetUtilization is the multiplier applied to SafeHourlyCeiling when fleet size <= 2 (e.g. 0.90 for 90%)
	SmallFleetUtilization float64
	// MultiWorkerLimit is the conservative requests per hour per IP when fleet size >= 3
	MultiWorkerLimit int
	// MinRestInterval is the required spacing between consecutive tasks on the same IP when fleet >= 3
	MinRestInterval time.Duration
	// SmallFleetRest is the minimum spacing between tasks when fleet <= 2
	SmallFleetRest time.Duration
}

// EffectiveHourlyLimit calculates the active hourly limit based on fleet size
func (p PlatformRatePolicy) EffectiveHourlyLimit(fleetSize int) int {
	if fleetSize <= 2 {
		util := p.SmallFleetUtilization
		if util <= 0 {
			util = 0.90
		}
		limit := int(float64(p.SafeHourlyCeiling)*util + 0.5)
		if limit < 1 {
			limit = 1
		}
		return limit
	}
	if p.MultiWorkerLimit > 0 {
		return p.MultiWorkerLimit
	}
	return p.SafeHourlyCeiling
}

// EffectiveRestInterval returns the required quiet time between requests based on fleet size
func (p PlatformRatePolicy) EffectiveRestInterval(fleetSize int) time.Duration {
	if fleetSize <= 2 && p.SmallFleetRest > 0 {
		return p.SmallFleetRest
	}
	return p.MinRestInterval
}

// DefaultPlatformPolicies contains calibrated safe limits for sensitive platforms.
// Twitter/X syndication: actual observed limit is ~30 req/hr/IP before 429 risk.
// We target 50% safety margin → 15 req/hr ceiling, 12 multi-worker limit.
// Reddit RSS: public unauthenticated feeds with ETag support; 60 req/min safe
// per IP (Android Guest LOID), so per-worker hourly limits are very conservative.
var DefaultPlatformPolicies = map[string]PlatformRatePolicy{
	"twitter_x": {
		SafeHourlyCeiling:     15,                // 50% of actual ~30 req/hr/IP limit
		SmallFleetUtilization: 0.85,              // 85% of 15 = ~13 req/hr per worker (1-2 fleet)
		MultiWorkerLimit:      12,                // 12 req/hr per worker when >= 3 workers
		MinRestInterval:       120 * time.Second, // 2 mins spacing for >=3 workers
		SmallFleetRest:        150 * time.Second, // 2.5 mins spacing for 1-2 workers
	},
	"reddit": {
		SafeHourlyCeiling:     60,                 // 60 req/hr safe ceiling per IP (Android Guest LOID)
		SmallFleetUtilization: 0.85,               // 85% of 60 = ~51 req/hr per worker (1-2 fleet)
		MultiWorkerLimit:      50,                 // 50 req/hr per worker when >= 3 workers
		MinRestInterval:       45 * time.Second,   // 45s spacing for >=3 workers (ETag-backed, mostly 304s)
		SmallFleetRest:        60 * time.Second,   // 60s spacing for 1-2 workers
	},
}

// IPReputation tracks rate-limit velocity, platform request history, and penalty status for a worker's public IP
type IPReputation struct {
	// 1-Hour rolling window of request timestamps per platform (lowercase source_code)
	PlatformRequests map[string][]time.Time
	// Last time this IP scraped each platform (lowercase source_code)
	PlatformLastUsed map[string]time.Time
	// 1-Hour rolling window of all request timestamps (auto-pruned)
	RecentRequests []time.Time
	// Domain/Source -> Cooldown expiration timestamp (for 429 rate limits)
	PlatformCooldowns map[string]time.Time
	// Domain/Source -> Hard block flag (for 403 / Cloudflare WAF bans)
	HardBlocked map[string]bool
}

// CountRecentPlatformRequests returns the number of requests to sourceCode strictly after since
func (rep *IPReputation) CountRecentPlatformRequests(sourceCode string, since time.Time) int {
	reqs, ok := rep.PlatformRequests[sourceCode]
	if !ok {
		return 0
	}
	count := 0
	for _, ts := range reqs {
		if ts.After(since) {
			count++
		}
	}
	return count
}

// WorkerPlatformUsage snapshots a worker's hourly rate and rest status for logging and telemetry
type WorkerPlatformUsage struct {
	HourlyCount     int
	HourlyLimit     int
	LastScrapedAt   time.Time
	MinRestRequired time.Duration
	IsResting       bool
}

// Registry manages the live worker pool and IP-level rate-limit reputation
type Registry struct {
	mu       sync.RWMutex
	workers  map[string]*WorkerSession // Keyed by NodeID
	ipLedger map[string]*IPReputation  // Keyed by clean remote IP (without port)
	policies map[string]PlatformRatePolicy
	wakeChan chan struct{}
}

// New creates a new Worker Registry
func New() *Registry {
	r := &Registry{
		workers:  make(map[string]*WorkerSession),
		ipLedger: make(map[string]*IPReputation),
		policies: make(map[string]PlatformRatePolicy),
		wakeChan: make(chan struct{}, 10),
	}

	for k, v := range DefaultPlatformPolicies {
		r.policies[k] = v
	}

	// Background cleaner: prunes requests older than 1 hour every 2 minutes
	go r.startHistoryPruner()
	return r
}

// SetPlatformPolicy configures custom policy for a specific source
func (r *Registry) SetPlatformPolicy(sourceCode string, policy PlatformRatePolicy) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.policies[strings.ToLower(sourceCode)] = policy
}

// WakeChannel returns the event channel triggered when an idle worker connects or becomes free
func (r *Registry) WakeChannel() <-chan struct{} {
	return r.wakeChan
}

// TriggerWake notifies the dispatcher that work can be pushed
func (r *Registry) TriggerWake() {
	select {
	case r.wakeChan <- struct{}{}:
	default:
	}
}

// Register adds or updates a connected worker session
func (r *Registry) Register(nodeID, remoteAddr string, stream scraperpb.ScraperService_StreamPipelineServer) *WorkerSession {
	cleanIP := extractIP(remoteAddr)

	r.mu.Lock()
	session := &WorkerSession{
		NodeID:      nodeID,
		RemoteIP:    cleanIP,
		Stream:      stream,
		ConnectedAt: time.Now().UTC(),
		IsBusy:      false,
	}
	r.workers[nodeID] = session

	if _, exists := r.ipLedger[cleanIP]; !exists {
		r.ipLedger[cleanIP] = &IPReputation{
			PlatformRequests:  make(map[string][]time.Time),
			PlatformLastUsed:  make(map[string]time.Time),
			RecentRequests:    make([]time.Time, 0, 100),
			PlatformCooldowns: make(map[string]time.Time),
			HardBlocked:       make(map[string]bool),
		}
	}
	r.mu.Unlock()

	r.TriggerWake()
	return session
}

// Unregister removes a disconnected worker session
func (r *Registry) Unregister(nodeID string) *scraperpb.TaskAssignment {
	r.mu.Lock()
	defer r.mu.Unlock()

	session, exists := r.workers[nodeID]
	if !exists {
		return nil
	}

	unfinishedTask := session.CurrentTask
	delete(r.workers, nodeID)
	return unfinishedTask
}

// SetWorkerBusy marks worker state and tracks current task
func (r *Registry) SetWorkerBusy(nodeID string, task *scraperpb.TaskAssignment) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if w, exists := r.workers[nodeID]; exists {
		w.IsBusy = true
		w.CurrentTask = task
		w.TaskAssignedAt = time.Now()
		leaseSec := 60
		if task != nil && task.LeaseSeconds > 0 {
			leaseSec = int(task.LeaseSeconds)
		}
		w.LeaseDuration = time.Duration(leaseSec) * time.Second

		sourceCode := ""
		if task != nil {
			sourceCode = task.SourceCode
		}
		r.recordRequestLocked(w.RemoteIP, sourceCode)
	}
}

// SetWorkerFree marks worker as idle and clears current task
func (r *Registry) SetWorkerFree(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if w, exists := r.workers[nodeID]; exists {
		w.IsBusy = false
		w.CurrentTask = nil
		w.TaskAssignedAt = time.Time{}
		w.LeaseDuration = 0
	}
	r.TriggerWake()
}

// FindIdleWorker picks any idle worker not in excludeNodeIDs, auto-recovering any stale leases
func (r *Registry) FindIdleWorker(excludeNodeIDs map[string]bool) *WorkerSession {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := time.Now()
	for _, w := range r.workers {
		if w.IsBusy && !w.TaskAssignedAt.IsZero() {
			leaseDur := w.LeaseDuration
			if leaseDur <= 0 {
				leaseDur = 60 * time.Second
			}
			if now.Sub(w.TaskAssignedAt) > (leaseDur + 15*time.Second) {
				w.IsBusy = false
				w.CurrentTask = nil
				w.TaskAssignedAt = time.Time{}
				w.LeaseDuration = 0
			}
		}

		if !w.IsBusy && (excludeNodeIDs == nil || !excludeNodeIDs[w.NodeID]) {
			return w
		}
	}
	return nil
}

// GetAllNodeIDs returns a slice of all currently registered node IDs
func (r *Registry) GetAllNodeIDs() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	ids := make([]string, 0, len(r.workers))
	for id := range r.workers {
		ids = append(ids, id)
	}
	return ids
}

// isWorkerEligibleLocked determines if a worker can accept a task for sourceCode right now
func (r *Registry) isWorkerEligibleLocked(w *WorkerSession, sourceCode string, fleetSize int, now time.Time) (bool, string) {
	if w.IsBusy {
		// Watchdog auto-recovery: If assigned task exceeded lease duration + 15s, clear busy state
		leaseDur := w.LeaseDuration
		if leaseDur <= 0 {
			leaseDur = 60 * time.Second
		}
		if !w.TaskAssignedAt.IsZero() && now.Sub(w.TaskAssignedAt) > (leaseDur+15*time.Second) {
			w.IsBusy = false
			w.CurrentTask = nil
			w.TaskAssignedAt = time.Time{}
			w.LeaseDuration = 0
		} else {
			return false, "worker is busy"
		}
	}

	key := strings.ToLower(sourceCode)
	rep, hasRep := r.ipLedger[w.RemoteIP]
	if !hasRep {
		return true, ""
	}

	// 1. Permanent Hard Block check (403 / Cloudflare WAF ban)
	if rep.HardBlocked[key] {
		return false, "IP hard blocked for this source"
	}

	// 2. Temporary Cooldown check (e.g. 429 Too Many Requests response)
	if cd, inCD := rep.PlatformCooldowns[key]; inCD && cd.After(now) {
		return false, fmt.Sprintf("IP in 429 cooldown until %v", cd)
	}

	// 3. Platform Rate Policy check (e.g. twitter_x, reddit)
	policy, hasPolicy := r.policies[key]
	if !hasPolicy {
		// Non-risky platform (e.g. rss, hacker_news): no hourly quota or mandatory rest interval
		return true, ""
	}

	// 3a. Mandatory rest period between consecutive scrapes on this IP
	minRest := policy.EffectiveRestInterval(fleetSize)
	if lastUsed, ok := rep.PlatformLastUsed[key]; ok && minRest > 0 {
		if elapsed := now.Sub(lastUsed); elapsed < minRest {
			return false, fmt.Sprintf("resting (elapsed %v < min rest %v)", elapsed.Round(time.Second), minRest)
		}
	}

	// 3b. Safe hourly ceiling check
	oneHourAgo := now.Add(-1 * time.Hour)
	recentCount := rep.CountRecentPlatformRequests(key, oneHourAgo)
	hourlyLimit := policy.EffectiveHourlyLimit(fleetSize)
	if recentCount >= hourlyLimit {
		return false, fmt.Sprintf("hourly limit reached (%d/%d)", recentCount, hourlyLimit)
	}

	return true, ""
}

// FindEligibleWorker picks an idle worker eligible for the task, prioritizing workers
// with the lowest platform utilization in the last hour and longest rest spacing.
func (r *Registry) FindEligibleWorker(sourceCode, targetDomain string) *WorkerSession {
	r.mu.RLock()
	defer r.mu.RUnlock()

	now := time.Now()
	key := strings.ToLower(sourceCode)
	fleetSize := len(r.workers)
	oneHourAgo := now.Add(-1 * time.Hour)

	var bestWorker *WorkerSession
	bestCount := 999999
	var oldestScrape time.Time

	for _, w := range r.workers {
		eligible, _ := r.isWorkerEligibleLocked(w, key, fleetSize, now)
		if !eligible {
			continue
		}

		count := 0
		var lastUsed time.Time
		if rep, ok := r.ipLedger[w.RemoteIP]; ok {
			count = rep.CountRecentPlatformRequests(key, oneHourAgo)
			lastUsed = rep.PlatformLastUsed[key]
		}

		// Select worker with lowest platform usage in the last hour
		// Tie-breaker: oldest lastUsed time (or never used)
		if bestWorker == nil || count < bestCount || (count == bestCount && (lastUsed.IsZero() || lastUsed.Before(oldestScrape))) {
			bestWorker = w
			bestCount = count
			oldestScrape = lastUsed
		}
	}

	return bestWorker
}

// GetIneligibleSources inspects currently idle workers and returns any platforms for which
// NO idle worker is currently eligible (e.g. all idle workers are resting or reached hourly cap).
func (r *Registry) GetIneligibleSources() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	now := time.Now()
	fleetSize := len(r.workers)

	var idleWorkers []*WorkerSession
	for _, w := range r.workers {
		if !w.IsBusy {
			idleWorkers = append(idleWorkers, w)
		}
	}

	if len(idleWorkers) == 0 {
		return nil
	}

	var ineligible []string
	for sourceCode := range r.policies {
		hasEligible := false
		for _, w := range idleWorkers {
			eligible, _ := r.isWorkerEligibleLocked(w, sourceCode, fleetSize, now)
			if eligible {
				hasEligible = true
				break
			}
		}
		if !hasEligible {
			ineligible = append(ineligible, sourceCode)
		}
	}

	return ineligible
}

// GetWorkerPlatformUsage snapshots a worker's hourly rate and rest status for logging and telemetry
func (r *Registry) GetWorkerPlatformUsage(nodeID, sourceCode string) WorkerPlatformUsage {
	r.mu.RLock()
	defer r.mu.RUnlock()

	w, exists := r.workers[nodeID]
	if !exists {
		return WorkerPlatformUsage{}
	}

	key := strings.ToLower(sourceCode)
	policy, hasPolicy := r.policies[key]
	fleetSize := len(r.workers)

	limit := 0
	var minRest time.Duration
	if hasPolicy {
		limit = policy.EffectiveHourlyLimit(fleetSize)
		minRest = policy.EffectiveRestInterval(fleetSize)
	}

	rep, hasRep := r.ipLedger[w.RemoteIP]
	if !hasRep {
		return WorkerPlatformUsage{
			HourlyLimit:     limit,
			MinRestRequired: minRest,
		}
	}

	oneHourAgo := time.Now().Add(-1 * time.Hour)
	count := rep.CountRecentPlatformRequests(key, oneHourAgo)
	lastUsed := rep.PlatformLastUsed[key]
	isResting := false
	if !lastUsed.IsZero() && minRest > 0 {
		if time.Since(lastUsed) < minRest {
			isResting = true
		}
	}

	return WorkerPlatformUsage{
		HourlyCount:     count,
		HourlyLimit:     limit,
		LastScrapedAt:   lastUsed,
		MinRestRequired: minRest,
		IsResting:       isResting,
	}
}

// RecordCooldown sets a temporary cooldown for a specific worker IP on a source
func (r *Registry) RecordCooldown(remoteIP, sourceCode string, duration time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()

	cleanIP := extractIP(remoteIP)
	rep, exists := r.ipLedger[cleanIP]
	if !exists {
		rep = &IPReputation{
			PlatformRequests:  make(map[string][]time.Time),
			PlatformLastUsed:  make(map[string]time.Time),
			RecentRequests:    make([]time.Time, 0, 100),
			PlatformCooldowns: make(map[string]time.Time),
			HardBlocked:       make(map[string]bool),
		}
		r.ipLedger[cleanIP] = rep
	}

	rep.PlatformCooldowns[strings.ToLower(sourceCode)] = time.Now().Add(duration)
}

// ResetPlatformRest clears the rest interval for an IP on a platform when heavy syndication/scrape was skipped
func (r *Registry) ResetPlatformRest(remoteIP, sourceCode string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	cleanIP := extractIP(remoteIP)
	rep, exists := r.ipLedger[cleanIP]
	if !exists {
		return
	}

	key := strings.ToLower(sourceCode)
	delete(rep.PlatformLastUsed, key)
	if reqs := rep.PlatformRequests[key]; len(reqs) > 0 {
		rep.PlatformRequests[key] = reqs[:len(reqs)-1]
	}
	if len(rep.RecentRequests) > 0 {
		rep.RecentRequests = rep.RecentRequests[:len(rep.RecentRequests)-1]
	}
}

// RecordHardBlock marks an IP as blocked (403 / Cloudflare WAF ban) on a domain
func (r *Registry) RecordHardBlock(remoteIP, sourceCode string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	cleanIP := extractIP(remoteIP)
	rep, exists := r.ipLedger[cleanIP]
	if !exists {
		rep = &IPReputation{
			PlatformRequests:  make(map[string][]time.Time),
			PlatformLastUsed:  make(map[string]time.Time),
			RecentRequests:    make([]time.Time, 0, 100),
			PlatformCooldowns: make(map[string]time.Time),
			HardBlocked:       make(map[string]bool),
		}
		r.ipLedger[cleanIP] = rep
	}

	rep.HardBlocked[strings.ToLower(sourceCode)] = true
}

// DispatcherStats snapshots current fleet metrics for monitor-main
func (r *Registry) DispatcherStats(regularPending, discoveryPending, queueInProgress, queueFailed int, topQueue []monitor.LiveQueueItem) monitor.DispatcherStats {
	r.mu.RLock()
	defer r.mu.RUnlock()

	active := 0
	idle := 0
	assignments := make([]monitor.MicroAssignment, 0, len(r.workers))

	for _, w := range r.workers {
		if w.IsBusy {
			active++
			source := "unknown"
			step := "processing"
			if w.CurrentTask != nil {
				source = w.CurrentTask.SourceCode
				step = fmt.Sprintf("Scraping: %s", w.CurrentTask.Target)
			}
			assignments = append(assignments, monitor.MicroAssignment{
				MicroID: w.NodeID,
				Source:  source,
				Step:    step,
			})
		} else {
			idle++
		}
	}

	var totalDwell float64
	for _, it := range topQueue {
		totalDwell += it.DwellSec
	}
	avgDwellMS := 0.0
	if len(topQueue) > 0 {
		avgDwellMS = math.Round((totalDwell / float64(len(topQueue)) * 1000) * 10) / 10
	}

	return monitor.DispatcherStats{
		QueuePending:          regularPending + discoveryPending,
		QueueRegularPending:   regularPending,
		QueueDiscoveryPending: discoveryPending,
		QueueInProgress:       queueInProgress,
		QueueFailed:           queueFailed,
		ActiveMicros:          active,
		IdleMicros:            idle,
		Assignments:           assignments,
		TopQueue:              topQueue,
		AvgDwellTimeMS:        avgDwellMS,
	}
}

// Count returns total, active, and idle worker counts, recovering any stale leases
func (r *Registry) Count() (total, active, idle int) {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := time.Now()
	total = len(r.workers)
	for _, w := range r.workers {
		if w.IsBusy && !w.TaskAssignedAt.IsZero() {
			leaseDur := w.LeaseDuration
			if leaseDur <= 0 {
				leaseDur = 60 * time.Second
			}
			if now.Sub(w.TaskAssignedAt) > (leaseDur + 15*time.Second) {
				w.IsBusy = false
				w.CurrentTask = nil
				w.TaskAssignedAt = time.Time{}
				w.LeaseDuration = 0
			}
		}

		if w.IsBusy {
			active++
		} else {
			idle++
		}
	}
	return total, active, idle
}

// ClearWorkerBusyByTask marks the worker idle if its current assigned task matches taskID
func (r *Registry) ClearWorkerBusyByTask(taskID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, w := range r.workers {
		if w.CurrentTask != nil && w.CurrentTask.TaskId == taskID {
			w.IsBusy = false
			w.CurrentTask = nil
			w.TaskAssignedAt = time.Time{}
			w.LeaseDuration = 0
		}
	}
	r.TriggerWake()
}

func (r *Registry) recordRequestLocked(cleanIP, sourceCode string) {
	rep, exists := r.ipLedger[cleanIP]
	if !exists {
		rep = &IPReputation{
			PlatformRequests:  make(map[string][]time.Time),
			PlatformLastUsed:  make(map[string]time.Time),
			RecentRequests:    make([]time.Time, 0, 100),
			PlatformCooldowns: make(map[string]time.Time),
			HardBlocked:       make(map[string]bool),
		}
		r.ipLedger[cleanIP] = rep
	}

	now := time.Now()
	rep.RecentRequests = append(rep.RecentRequests, now)

	if sourceCode != "" {
		key := strings.ToLower(sourceCode)
		rep.PlatformRequests[key] = append(rep.PlatformRequests[key], now)
		rep.PlatformLastUsed[key] = now
	}
}

func (r *Registry) startHistoryPruner() {
	ticker := time.NewTicker(2 * time.Minute)
	for range ticker.C {
		r.pruneOldRequests()
	}
}

func (r *Registry) pruneOldRequests() {
	r.mu.Lock()
	defer r.mu.Unlock()

	oneHourAgo := time.Now().Add(-1 * time.Hour)
	for _, rep := range r.ipLedger {
		validIdx := 0
		for _, ts := range rep.RecentRequests {
			if ts.After(oneHourAgo) {
				rep.RecentRequests[validIdx] = ts
				validIdx++
			}
		}
		rep.RecentRequests = rep.RecentRequests[:validIdx]

		for src, reqs := range rep.PlatformRequests {
			pIdx := 0
			for _, ts := range reqs {
				if ts.After(oneHourAgo) {
					reqs[pIdx] = ts
					pIdx++
				}
			}
			rep.PlatformRequests[src] = reqs[:pIdx]
		}
	}
}

func extractIP(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err == nil && host != "" {
		return host
	}
	return strings.TrimSpace(addr)
}
