package scheduler

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"manger-ampere/internal/db"
	"manger-ampere/internal/monitor"
)

type mockRoundTripper struct {
	fn func(req *http.Request) (*http.Response, error)
}

func (m *mockRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return m.fn(req)
}

func TestSchedulerSourcesJSONGuardRail(t *testing.T) {
	ctx := context.Background()
	store := db.NewMemoryStore()
	mon, _ := monitor.New(monitor.Config{NodeID: "test-node"})

	// Case 1: Non-existent file halts scheduler immediately
	schedMissing := New("non_existent_sources.json", store, mon)
	err := schedMissing.Start(ctx)
	if err == nil {
		t.Fatalf("Expected error on missing sources.json, got nil")
	}
	if !schedMissing.IsHalted() {
		t.Fatalf("Expected scheduler to be halted on missing sources.json")
	}

	// Case 2: Invalid/corrupted JSON halts scheduler
	tmpDir := t.TempDir()
	badJSONFile := filepath.Join(tmpDir, "bad_sources.json")
	_ = os.WriteFile(badJSONFile, []byte(`{ "invalid": json without closing }`), 0644)

	schedBad := New(badJSONFile, store, mon)
	err = schedBad.Start(ctx)
	if err == nil {
		t.Fatalf("Expected error on malformed sources.json, got nil")
	}
	if !schedBad.IsHalted() {
		t.Fatalf("Expected scheduler to be halted on corrupted sources.json")
	}

	// Case 3: Valid sources.json starts scheduler and syncs sources cleanly
	goodJSONFile := filepath.Join(tmpDir, "good_sources.json")
	goodData := `[
		{
			"source_code": "twitter_x",
			"vertical": "ai",
			"target": "sama",
			"name": "Sam Altman on X",
			"check_interval_seconds": 3600,
			"priority": 10
		}
	]`
	_ = os.WriteFile(goodJSONFile, []byte(goodData), 0644)

	schedGood := New(goodJSONFile, store, mon)
	err = schedGood.Start(ctx)
	if err != nil {
		t.Fatalf("Expected clean start on valid sources.json, got: %v", err)
	}
	defer schedGood.Stop()

	if schedGood.IsHalted() {
		t.Fatalf("Expected scheduler to NOT be halted on valid config")
	}

	// Verify sources were synced into store
	active, err := store.GetActiveSources(ctx)
	if err != nil || len(active) != 1 {
		t.Fatalf("Expected 1 active source synced, got %d (err: %v)", len(active), err)
	}
	if active[0].Target != "sama" {
		t.Fatalf("Expected target 'sama', got %s", active[0].Target)
	}
}

func TestSchedulerHotReload(t *testing.T) {
	ctx := context.Background()
	store := db.NewMemoryStore()
	mon, _ := monitor.New(monitor.Config{NodeID: "test-node"})

	tmpDir := t.TempDir()
	jsonFile := filepath.Join(tmpDir, "sources.json")
	initialData := `[
		{
			"source_code": "rss",
			"vertical": "tech",
			"target": "https://openai.com/feed.xml",
			"name": "OpenAI Feed",
			"check_interval_seconds": 3600,
			"priority": 5
		}
	]`
	_ = os.WriteFile(jsonFile, []byte(initialData), 0644)

	sched := New(jsonFile, store, mon)
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("Failed starting scheduler: %v", err)
	}
	defer sched.Stop()

	// Wait 10ms and append a new source
	time.Sleep(20 * time.Millisecond)
	updatedData := `[
		{
			"source_code": "rss",
			"vertical": "tech",
			"target": "https://openai.com/feed.xml",
			"name": "OpenAI Feed",
			"check_interval_seconds": 3600,
			"priority": 5
		},
		{
			"source_code": "twitter_x",
			"vertical": "ai",
			"target": "karpathy",
			"name": "Andrej Karpathy",
			"check_interval_seconds": 7200,
			"priority": 9
		}
	]`
	_ = os.WriteFile(jsonFile, []byte(updatedData), 0644)

	// Trigger hot-reload check
	if err := sched.checkHotReload(ctx); err != nil {
		t.Fatalf("Hot-reload check failed: %v", err)
	}

	active, err := store.GetActiveSources(ctx)
	if err != nil || len(active) != 2 {
		t.Fatalf("Expected 2 active sources after hot-reload, got %d (err: %v)", len(active), err)
	}
}

func TestSchedulerDirectoryModeCompilation(t *testing.T) {
	ctx := context.Background()
	store := db.NewMemoryStore()
	mon, _ := monitor.New(monitor.Config{NodeID: "test-node"})

	tmpDir := t.TempDir()
	file1 := filepath.Join(tmpDir, "ai.json")
	_ = os.WriteFile(file1, []byte(`{
		"vertical": "ai",
		"archetypes": [
			{
				"id": 1,
				"name": "AI Models",
				"reddit": [{"subreddit": "LocalLLaMA", "tier": "R1"}],
				"x_twitter": [{"handle": "karpathy", "tier": "X1"}]
			}
		]
	}`), 0644)

	file2 := filepath.Join(tmpDir, "software.json")
	_ = os.WriteFile(file2, []byte(`{
		"vertical": "software",
		"archetypes": [
			{
				"id": 1,
				"name": "Dev Tools",
				"reddit": [{"subreddit": "r/localllama", "tier": "R2"}],
				"substack_and_newsletters": [{"title": "React Blog", "feed_url": "https://react.dev/feed.xml"}]
			}
		]
	}`), 0644)

	sched := New(tmpDir, store, mon)
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("Failed starting scheduler with sources directory: %v", err)
	}
	defer sched.Stop()

	active, err := store.GetActiveSources(ctx)
	if err != nil {
		t.Fatalf("GetActiveSources failed: %v", err)
	}

	// LocalLLaMA (reddit), karpathy (twitter_x), React Blog (rss) = 3 unique deduplicated sources!
	if len(active) != 3 {
		t.Fatalf("Expected 3 deduplicated sources, got %d", len(active))
	}

	// Check that LocalLLaMA has combined vertical "ai,software" and higher priority R1 (9)
	for _, s := range active {
		if s.SourceCode == "reddit" && s.Target == "LocalLLaMA" {
			if s.Priority != 9 {
				t.Errorf("Expected Priority 9 (R1), got %d", s.Priority)
			}
			if s.Vertical != "ai,software" {
				t.Errorf("Expected combined vertical 'ai,software', got '%s'", s.Vertical)
			}
		}
	}

	// Verify main_sources.generated.json exists
	genFile := filepath.Join(tmpDir, "main_sources.generated.json")
	if _, err := os.Stat(genFile); os.IsNotExist(err) {
		t.Errorf("Expected main_sources.generated.json to be created in sources directory")
	}
}

func TestTwitterPreFlightCheck(t *testing.T) {
	ctx := context.Background()
	store := db.NewMemoryStore()
	mon, _ := monitor.New(monitor.Config{NodeID: "test-node"})

	// Setup mock sources:
	// 1. sama: SinceTimestamp = 7978 (due) -> FxTwitter returns 7978 -> skip!
	// 2. karpathy: SinceTimestamp = 10150 (due) -> FxTwitter returns 10160 -> enqueue!
	// 3. transient_user: SinceTimestamp = 100 (due) -> 500 error -> fallback enqueue!
	// 4. deleted_user: SinceTimestamp = 50 (due) -> 404 error -> touch with 24h backoff, NOT enqueued!
	// 5. brand_new_user: SinceTimestamp = 0 (due) -> initial enqueue directly WITHOUT FxTwitter call!
	store.SyncSources(ctx, []db.Source{
		{
			ID:                   1,
			SourceCode:           "twitter_x",
			Target:               "sama",
			SinceTimestamp:       7978,
			CheckIntervalSeconds: 3600,
			IsActive:             true,
		},
		{
			ID:                   2,
			SourceCode:           "twitter_x",
			Target:               "karpathy",
			SinceTimestamp:       10150,
			CheckIntervalSeconds: 3600,
			IsActive:             true,
		},
		{
			ID:                   3,
			SourceCode:           "twitter_x",
			Target:               "transient_user",
			SinceTimestamp:       100,
			CheckIntervalSeconds: 3600,
			IsActive:             true,
		},
		{
			ID:                   4,
			SourceCode:           "twitter_x",
			Target:               "deleted_user",
			SinceTimestamp:       50,
			CheckIntervalSeconds: 3600,
			IsActive:             true,
		},
		{
			ID:                   5,
			SourceCode:           "twitter_x",
			Target:               "brand_new_user",
			SinceTimestamp:       0,
			CheckIntervalSeconds: 3600,
			IsActive:             true,
		},
	})

	httpCallCount := 0
	sched := New("dummy.json", store, mon)
	sched.httpClient = &http.Client{
		Transport: &mockRoundTripper{
			fn: func(req *http.Request) (*http.Response, error) {
				httpCallCount++
				path := req.URL.Path
				switch path {
				case "/sama":
					// Unchanged tweet count (7978 <= 7978) -> skip
					tbody := `{"code":200,"message":"OK","user":{"screen_name":"sama","tweets":7978}}`
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       io.NopCloser(bytes.NewBufferString(tbody)),
						Header:     make(http.Header),
					}, nil
				case "/karpathy":
					// Increased tweet count (10160 > 10150) -> enqueue
					tbody := `{"code":200,"message":"OK","user":{"screen_name":"karpathy","tweets":10160}}`
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       io.NopCloser(bytes.NewBufferString(tbody)),
						Header:     make(http.Header),
					}, nil
				case "/transient_user":
					// Error status 500 -> fallback enqueue
					return &http.Response{
						StatusCode: http.StatusInternalServerError,
						Body:       io.NopCloser(bytes.NewBufferString(`internal error`)),
						Header:     make(http.Header),
					}, nil
				case "/deleted_user":
					// Error status 404 -> Not found, do NOT enqueue!
					return &http.Response{
						StatusCode: http.StatusNotFound,
						Body:       io.NopCloser(bytes.NewBufferString(`not found`)),
						Header:     make(http.Header),
					}, nil
				case "/brand_new_user":
					// Should NEVER be called because SinceTimestamp == 0!
					t.Errorf("FxTwitter should NOT be queried for brand_new_user (SinceTimestamp == 0)")
					return nil, fmt.Errorf("unexpected call")
				default:
					return nil, fmt.Errorf("unexpected url %s", path)
				}
			},
		},
	}

	// Run pre-flight check
	sched.checkDueTwitterSources(ctx)

	// Verify HTTP calls: brand_new_user (0) had no HTTP call, so exactly 4 calls: sama, karpathy, transient_user, deleted_user
	if httpCallCount != 4 {
		t.Fatalf("Expected 4 FxTwitter HTTP calls, got %d", httpCallCount)
	}

	// Verify queue counts:
	// - sama: skipped!
	// - karpathy: enqueued!
	// - transient_user: fallback enqueued!
	// - deleted_user: 404 skipped!
	// - brand_new_user: initial enqueued directly!
	// Total pending tasks = 3 (karpathy + transient_user + brand_new_user)
	pending, _, _, err := store.GetQueueCounts(ctx)
	if err != nil {
		t.Fatalf("GetQueueCounts failed: %v", err)
	}
	if pending != 3 {
		t.Fatalf("Expected 3 enqueued tasks (karpathy + transient_user + brand_new_user), got %d", pending)
	}

	// Verify sama and deleted_user were touched (LastScrapedAt != nil)
	active, _ := store.GetActiveSources(ctx)
	for _, a := range active {
		if a.Target == "sama" || a.Target == "deleted_user" {
			if a.LastScrapedAt == nil {
				t.Fatalf("Expected %s LastScrapedAt to be touched, got nil", a.Target)
			}
		}
	}
}
