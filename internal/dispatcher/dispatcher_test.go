package dispatcher

import (
	"context"
	"testing"
	"time"

	"manger-ampere/internal/db"
	"manger-ampere/internal/monitor"
	"manger-ampere/internal/registry"
	"manger-ampere/proto/scraperpb"
)

type mockStream struct {
	scraperpb.ScraperService_StreamPipelineServer
	sentTasks chan *scraperpb.TaskAssignment
}

func newMockStream() *mockStream {
	return &mockStream{
		sentTasks: make(chan *scraperpb.TaskAssignment, 10),
	}
}

func (m *mockStream) Send(task *scraperpb.TaskAssignment) error {
	m.sentTasks <- task
	return nil
}

func (m *mockStream) Context() context.Context {
	return context.Background()
}

func TestDispatcherFleetUpdate(t *testing.T) {
	store := db.NewMemoryStore()
	reg := registry.New()
	mon, _ := monitor.New(monitor.Config{NodeID: "test-ampere", HeartbeatInterval: 10 * time.Second})

	disp := New(store, reg, mon, false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Register a mock worker
	mock1 := newMockStream()
	reg.Register("micro-test-01", "127.0.0.1:54321", mock1)

	// Trigger a fleet update
	downloadURL := "http://ampere:8081/downloads/scraper-micro"
	disp.TriggerFleetUpdate(downloadURL)

	if !disp.IsUpdatePending() {
		t.Fatalf("Expected update to be pending")
	}

	// Run dispatchNext
	disp.dispatchNext(ctx)

	// Verify worker received system_update task
	select {
	case task := <-mock1.sentTasks:
		if task.SourceCode != "system_update" {
			t.Errorf("Expected task SourceCode 'system_update', got '%s'", task.SourceCode)
		}
		if task.Target != downloadURL {
			t.Errorf("Expected target '%s', got '%s'", downloadURL, task.Target)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Timed out waiting for system_update task assignment")
	}
}

func TestDispatcherBypassesRestingSources(t *testing.T) {
	store := db.NewMemoryStore()
	reg := registry.New()
	mon, _ := monitor.New(monitor.Config{NodeID: "test-ampere", HeartbeatInterval: 10 * time.Second})

	disp := New(store, reg, mon, false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mock1 := newMockStream()
	reg.Register("micro-test-01", "127.0.0.1:54321", mock1)

	// Worker completed a twitter_x task 10 seconds ago (mandatory rest active)
	reg.SetWorkerBusy("micro-test-01", &scraperpb.TaskAssignment{
		TaskId:     "prev-task",
		SourceCode: "twitter_x",
		Target:     "sama",
	})
	reg.SetWorkerFree("micro-test-01")

	// Enqueue a high priority twitter_x task (Priority 10) AND a lower priority rss task (Priority 5)
	_ = store.SyncSources(ctx, []db.Source{
		{
			ID:                   1,
			SourceCode:           "twitter_x",
			Target:               "karpathy",
			Priority:             10,
			CheckIntervalSeconds: 3600,
			RateDelayMs:          1000,
			IsActive:             true,
		},
		{
			ID:                   2,
			SourceCode:           "rss",
			Target:               "https://openai.com/feed.xml",
			Priority:             5,
			CheckIntervalSeconds: 3600,
			RateDelayMs:          500,
			IsActive:             true,
		},
	})
	_, _ = store.EnqueueDueSources(ctx)

	// Run dispatchNext
	disp.dispatchNext(ctx)

	// Worker is resting from twitter_x, so the dispatcher MUST bypass twitter_x and dispatch 'rss'!
	select {
	case task := <-mock1.sentTasks:
		if task.SourceCode != "rss" {
			t.Fatalf("Expected dispatcher to bypass resting twitter_x and dispatch 'rss', got '%s'", task.SourceCode)
		}
		if task.Target != "https://openai.com/feed.xml" {
			t.Fatalf("Expected target 'https://openai.com/feed.xml', got '%s'", task.Target)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Timed out waiting for task assignment")
	}
}

func TestDispatcherFiltersTwitterWhenRouteXEnabled(t *testing.T) {
	store := db.NewMemoryStore()
	reg := registry.New()
	mon, _ := monitor.New(monitor.Config{NodeID: "test-ampere", HeartbeatInterval: 10 * time.Second})

	// When Route-X is enabled, remote micro-workers must NOT be assigned twitter_x tasks
	disp := New(store, reg, mon, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mock1 := newMockStream()
	reg.Register("micro-test-01", "127.0.0.1:54321", mock1)

	_ = store.SyncSources(ctx, []db.Source{
		{
			ID:                   1,
			SourceCode:           "twitter_x",
			Target:               "karpathy",
			Priority:             10,
			CheckIntervalSeconds: 3600,
			RateDelayMs:          1000,
			IsActive:             true,
		},
		{
			ID:                   2,
			SourceCode:           "rss",
			Target:               "https://openai.com/feed.xml",
			Priority:             5,
			CheckIntervalSeconds: 3600,
			RateDelayMs:          500,
			IsActive:             true,
		},
	})
	_, _ = store.EnqueueDueSources(ctx)

	// Run dispatchNext
	disp.dispatchNext(ctx)

	// Should dispatch 'rss', completely skipping 'twitter_x' because Route-X handles it
	select {
	case task := <-mock1.sentTasks:
		if task.SourceCode != "rss" {
			t.Fatalf("Expected dispatcher to bypass twitter_x for Route-X and assign 'rss', got '%s'", task.SourceCode)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Timed out waiting for task assignment")
	}
}
