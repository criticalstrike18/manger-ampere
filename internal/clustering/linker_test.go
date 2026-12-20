package clustering

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"manger-ampere/internal/db"
)

func TestKeyRotatorRoundRobinAndConcurrency(t *testing.T) {
	keys := []string{"key-alpha", "key-beta", "key-gamma", "key-delta", "key-epsilon"}
	rotator := NewKeyRotator(keys)

	if rotator.KeyCount() != 5 {
		t.Fatalf("expected 5 keys, got %d", rotator.KeyCount())
	}

	// Verify exact round robin
	for i := 0; i < 15; i++ {
		expectedKey := keys[i%5]
		gotKey := rotator.NextKey()
		if gotKey != expectedKey {
			t.Fatalf("cycle %d: expected %s, got %s", i, expectedKey, gotKey)
		}
	}

	// Concurrency test: 100 goroutines grabbing keys simultaneously
	var wg sync.WaitGroup
	keyUsage := sync.Map{}
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				k := rotator.NextKey()
				val, _ := keyUsage.LoadOrStore(k, new(int64))
				atomic.AddInt64(val.(*int64), 1)
			}
		}()
	}
	wg.Wait()

	// Verify all 5 keys were used roughly equally (5000 total / 5 = 1000 each)
	for _, k := range keys {
		val, ok := keyUsage.Load(k)
		if !ok {
			t.Fatalf("key %s was never used", k)
		}
		count := atomic.LoadInt64(val.(*int64))
		if count != 1000 {
			t.Fatalf("expected 1000 uses for %s, got %d", k, count)
		}
	}
}

func TestLoadGeminiAPIKeys(t *testing.T) {
	keys := LoadGeminiAPIKeys()
	if len(keys) == 0 {
		t.Log("Note: LoadGeminiAPIKeys found 0 keys (may be running in headless environment without GEMINI_API_KEYS or API_KEYS_FILE)")
	} else {
		t.Logf("Successfully discovered %d Gemini API keys from environment/disk", len(keys))
		if len(keys) < 5 {
			t.Logf("Discovered %d keys", len(keys))
		}
	}
}

func TestAIRouterArcLinker_MockServerFallback(t *testing.T) {
	var primaryHits int32
	var fallbackHits int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authHeader := r.Header.Get("Authorization")
		if authHeader != "Bearer test-airouter-token" {
			w.WriteHeader(http.StatusUnauthorized)
			w.Write([]byte(`{"error":"unauthorized"}`))
			return
		}

		if r.Header.Get("User-Agent") != "Evinous-Ampere/1.0" {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`{"error":"missing user agent"}`))
			return
		}

		urlPath := r.URL.Path

		if strings.Contains(urlPath, "gemini-3.5-flash-lite") {
			atomic.AddInt32(&primaryHits, 1)
			// Simulate upstream error to trigger model fallback
			w.WriteHeader(http.StatusBadGateway)
			w.Write([]byte(`{"error":"upstream 502"}`))
			return
		}

		if strings.Contains(urlPath, "gemini-3.1-flash-lite") {
			atomic.AddInt32(&fallbackHits, 1)
			respJSON := `{
				"candidates": [
					{
						"content": {
							"parts": [
								{
									"text": "{\n  \"is_continuation\": true,\n  \"confidence\": 0.96,\n  \"relationship\": \"DIRECT_SEQUEL\",\n  \"reason\": \"Candidate reports official verdict in the historical trial\",\n  \"footnote_context\": \"Follow-up to previous courtroom hearings\"\n}"
								}
							]
						}
					}
				]
			}`
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(respJSON))
			return
		}

		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	linker := NewAIRouterArcLinker(server.URL, "test-airouter-token", "gemini-3.5-flash-lite", "gemini-3.1-flash-lite", nil)

	ctx := context.Background()
	decision, err := linker.JudgeContinuation(ctx, "High-profile federal antitrust trial begins", "Judge delivers guilty verdict in landmark antitrust case")
	if err != nil {
		t.Fatalf("expected successful decision via AIRouter fallback, got error: %v", err)
	}

	if !decision.IsContinuation {
		t.Fatalf("expected is_continuation == true")
	}
	if decision.Relationship != "DIRECT_SEQUEL" {
		t.Fatalf("expected DIRECT_SEQUEL, got %s", decision.Relationship)
	}
	if atomic.LoadInt32(&primaryHits) == 0 {
		t.Fatalf("expected primary model call to be attempted")
	}
	if atomic.LoadInt32(&fallbackHits) == 0 {
		t.Fatalf("expected fallback model to be called after primary error")
	}
}

func TestGeminiArcLinker_MockServerKeyRotationAndFallback(t *testing.T) {
	var primaryHits int32
	var fallbackHits int32
	var primary429Count int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		urlPath := r.URL.Path
		queryKey := r.URL.Query().Get("key")

		if strings.Contains(urlPath, "gemini-3.5-flash-lite") {
			atomic.AddInt32(&primaryHits, 1)
			if queryKey == "key-1" {
				atomic.AddInt32(&primary429Count, 1)
				w.WriteHeader(http.StatusTooManyRequests)
				w.Write([]byte(`{"error":{"code":429,"message":"Resource exhausted","status":"RESOURCE_EXHAUSTED"}}`))
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte(`{"error":{"code":500,"message":"Internal server error","status":"INTERNAL"}}`))
			return
		}

		if strings.Contains(urlPath, "gemini-3.1-flash-lite") {
			atomic.AddInt32(&fallbackHits, 1)
			respJSON := `{
				"candidates": [
					{
						"content": {
							"parts": [
								{
									"text": "{\n  \"is_continuation\": true,\n  \"confidence\": 0.95,\n  \"relationship\": \"DIRECT_SEQUEL\",\n  \"reason\": \"Candidate reports direct arrest update to the historical shooting investigation\",\n  \"footnote_context\": \"Follows the ongoing police inquiry into the incident\"\n}"
								}
							]
						}
					}
				]
			}`
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(respJSON))
			return
		}

		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	keys := []string{"key-1", "key-2"}
	linker := NewGeminiArcLinker(keys, "gemini-3.5-flash-lite", "gemini-3.1-flash-lite", nil)
	linker.SetBaseURL(server.URL)

	ctx := context.Background()
	decision, err := linker.JudgeContinuation(ctx, "Police investigate shooting incident downtown", "Suspect arrested in connection with downtown shooting")
	if err != nil {
		t.Fatalf("expected successful decision via fallback, got error: %v", err)
	}

	if !decision.IsContinuation {
		t.Fatalf("expected is_continuation == true")
	}
	if decision.Relationship != "DIRECT_SEQUEL" {
		t.Fatalf("expected DIRECT_SEQUEL relationship, got %s", decision.Relationship)
	}
	if atomic.LoadInt32(&primary429Count) == 0 {
		t.Fatalf("expected primary 429 rotation to trigger")
	}
	if atomic.LoadInt32(&fallbackHits) == 0 {
		t.Fatalf("expected fallback model gemini-3.1-flash-lite to be called")
	}
}

// MockLinker allows unit testing of engine behavior with arbitrary judge responses
type mockJudgeLinker struct {
	continuationMap map[string]bool
}

func (m *mockJudgeLinker) JudgeContinuation(ctx context.Context, histHeadline, candHeadline string) (*ArcLinkDecision, error) {
	key := histHeadline + " -> " + candHeadline
	isCont, ok := m.continuationMap[key]
	if !ok {
		isCont = false
	}
	rel := "UNRELATED_THEMATIC_SIMILARITY"
	if isCont {
		rel = "DIRECT_SEQUEL"
	}
	return &ArcLinkDecision{
		IsContinuation:  isCont,
		Confidence:      0.95,
		Relationship:    rel,
		Reason:          "Mock judge evaluation",
		FootnoteContext: "Mock footnote context",
	}, nil
}

func TestEngine_ArcLinkerRejectsFalsePositivesAndApprovesTrueSequels(t *testing.T) {
	cfg := DefaultConfig()

	// Seed Article 1: Historical Arc
	histID := "cluster_hist_001"
	histOrigin := time.Now().UTC().Add(-72 * time.Hour)
	historical := []*db.StoryLifecycleRecord{
		{
			ClusterID:         histID,
			AnchorArticleID:   "art_hist_001",
			CanonicalHeadline: "White House Grounds Locked Down After Small Drone Crash",
			Vertical:          "POLITICS_POLICY",
			FirstSeenAt:       histOrigin,
		},
		{
			ClusterID:         "cluster_hist_002",
			AnchorArticleID:   "art_hist_002",
			CanonicalHeadline: "CRISPR Therapeutics Launches Groundbreaking Sickle Cell Trial in North America",
			Vertical:          "HEALTHCARE_BIO",
			FirstSeenAt:       histOrigin,
		},
	}

	// Candidate A: True sequel to drone crash (overlap on "White House", "Drone")
	candidateTrueSequel := &db.ClusterableArticleRecord{
		ID:                  "cand_true_001",
		Title:               "Secret Service Identifies Drone Operator in White House Crash Investigation",
		Content:             "Federal authorities have cleared the drone operator of malicious intent after the White House lockdown.",
		Vertical:            "POLITICS_POLICY",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.65,
		AudienceInterestPct: 80.0,
		ExtractedAt:         time.Now().UTC(),
		Embedding:           []float32{1.0, 0.0, 0.0},
	}

	// Candidate B: False positive (Overlap on "CRISPR", "North America", but totally different story)
	candidateFalsePositive := &db.ClusterableArticleRecord{
		ID:                  "cand_false_002",
		Title:               "Anthropic Releases Claude 3.5 Sonnet Across North America as CRISPR Lab Adopts AI Models",
		Content:             "Claude 3.5 Sonnet has launched in North America with synthetic biology labs leveraging automated reasoning.",
		Vertical:            "HEALTHCARE_BIO",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.65,
		AudienceInterestPct: 80.0,
		ExtractedAt:         time.Now().UTC(),
		Embedding:           []float32{0.0, 1.0, 0.0},
	}

	articles := []*db.ClusterableArticleRecord{candidateTrueSequel, candidateFalsePositive}

	mockLinker := &mockJudgeLinker{
		continuationMap: map[string]bool{
			"White House Grounds Locked Down After Small Drone Crash -> Secret Service Identifies Drone Operator in White House Crash Investigation": true,
			"CRISPR Therapeutics Launches Groundbreaking Sickle Cell Trial in North America -> Anthropic Releases Claude 3.5 Sonnet Across North America as CRISPR Lab Adopts AI Models": false,
		},
	}

	engine := NewEngineWithLinker(cfg, mockLinker)
	clusters := engine.FormClustersWithContext(context.Background(), articles, nil, historical)

	if len(clusters) != 2 {
		t.Fatalf("expected 2 clusters formed, got %d", len(clusters))
	}

	var sequelCluster, independentCluster *ClusterResult
	for _, c := range clusters {
		if c.SeedArticleID == "cand_true_001" {
			sequelCluster = c
		} else if c.SeedArticleID == "cand_false_002" {
			independentCluster = c
		}
	}

	if sequelCluster == nil {
		t.Fatalf("true sequel cluster not found")
	}
	if !sequelCluster.IsLinked {
		t.Fatalf("expected true sequel to be linked to historical parent arc")
	}
	if sequelCluster.ParentClusterID != histID {
		t.Fatalf("expected parent cluster ID %s, got %s", histID, sequelCluster.ParentClusterID)
	}
	if sequelCluster.ParentCanonicalHeadline != "White House Grounds Locked Down After Small Drone Crash" {
		t.Fatalf("expected parent canonical headline preserved, got %s", sequelCluster.ParentCanonicalHeadline)
	}

	if independentCluster == nil {
		t.Fatalf("false positive candidate cluster not found")
	}
	if independentCluster.IsLinked {
		t.Fatalf("expected AI judge to REJECT false positive linking between CRISPR and Claude, but got IsLinked=true!")
	}
	if independentCluster.ParentClusterID != "" {
		t.Fatalf("expected empty ParentClusterID for false positive, got %s", independentCluster.ParentClusterID)
	}
}

// TestLiveAIRouterArcLinker_Verification runs live against a configured AIRouter Gateway
func TestLiveAIRouterArcLinker_Verification(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping live network test in -short mode")
	}
	baseURL := os.Getenv("AIROUTER_URL")
	token := os.Getenv("AIROUTER_TOKEN")
	if baseURL == "" || token == "" {
		t.Skip("AIROUTER_URL and AIROUTER_TOKEN must be set to run live verification")
	}
	linker := NewAIRouterArcLinker(baseURL, token, "gemini-3.5-flash-lite", "gemini-3.1-flash-lite", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Test 1: Genuine continuation via AIRouter
	histStory := "White House Grounds Locked Down After Drone Crash"
	candStory := "Federal Investigators Clear Drone Operator in White House Incident"
	decision1, err := linker.JudgeContinuation(ctx, histStory, candStory)
	if err != nil {
		t.Fatalf("live AIRouter JudgeContinuation failed on sequel test: %v", err)
	}
	t.Logf("AIRouter Sequel Decision: is_continuation=%t, relationship=%s, reason=%s",
		decision1.IsContinuation, decision1.Relationship, decision1.Reason)
	if !decision1.IsContinuation {
		t.Fatalf("expected true continuation for White House drone sequel via AIRouter, got false")
	}

	// Test 2: Unrelated topic / false positive via AIRouter
	falseCandStory := "Anthropic Unveils Claude 3.5 Sonnet Model With Enhanced Coding Benchmarks"
	decision2, err := linker.JudgeContinuation(ctx, histStory, falseCandStory)
	if err != nil {
		t.Fatalf("live AIRouter JudgeContinuation failed on false positive test: %v", err)
	}
	t.Logf("AIRouter False Positive Decision: is_continuation=%t, relationship=%s, reason=%s",
		decision2.IsContinuation, decision2.Relationship, decision2.Reason)
	if decision2.IsContinuation {
		t.Fatalf("expected false continuation for Drone crash vs Claude Sonnet via AIRouter, got true")
	}
}

func TestLiveGeminiArcLinker_DirectVerification(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping live network test in -short mode")
	}
	keys := LoadGeminiAPIKeys()
	if len(keys) == 0 {
		t.Skip("skipping direct Gemini Arc Linker test: no API keys available in environment or Api_keys.txt")
	}

	linker := NewGeminiArcLinker(keys, "gemini-3.5-flash-lite", "gemini-3.1-flash-lite", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	histStory := "White House Grounds Locked Down After Drone Crash"
	candStory := "Federal Investigators Clear Drone Operator in White House Incident"
	decision, err := linker.JudgeContinuation(ctx, histStory, candStory)
	if err != nil {
		t.Fatalf("live direct JudgeContinuation failed on sequel test: %v", err)
	}
	if !decision.IsContinuation {
		t.Fatalf("expected true continuation for White House drone sequel, got false")
	}
}
