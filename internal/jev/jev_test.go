package jev

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"manger-ampere/internal/breaker"
	"manger-ampere/internal/db"
)

func TestClientEvaluate(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Header.Get("User-Agent") == "" {
			http.Error(w, "Missing user agent", http.StatusBadRequest)
			return
		}

		var req SystemOneRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		resp := SystemOneResponse{
			Model: "jev-1.13.0",
			Answers: map[string]AnswerItem{
				"signal_role": {
					Type:   "choice",
					Choice: "ground_truth_news",
				},
				"audience_interest_score": {
					Type:  "score",
					Score: 1.5,
				},
			},
			Usage: Usage{InputTokens: 100, OutputTokens: 20},
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	client := NewClient(server.URL, "test-token", 5*time.Second)
	res, err := client.Evaluate(context.Background(), &SystemOneRequest{
		Model: "jev-latest",
		State: "Test State",
		Questions: map[string]interface{}{
			"signal_role": map[string]interface{}{"type": "choice"},
		},
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Model != "jev-1.13.0" {
		t.Errorf("expected model jev-1.13.0, got %s", res.Model)
	}
	if res.Answers["signal_role"].Choice != "ground_truth_news" {
		t.Errorf("expected ground_truth_news, got %s", res.Answers["signal_role"].Choice)
	}
}

func TestBuildStatePrompt(t *testing.T) {
	art := &db.ArticleRecord{
		ID:            "art-123",
		Title:         "OpenAI Leadership Resigns Amid Backlash and Lawsuit",
		Summary:       "Massive internal dispute leading to multiple high-profile resignations.",
		Vertical:      "ai",
		SourceCode:    "techcrunch",
		Author:        "John Doe",
		Score:         450,
		CommentsCount: 120,
		RetweetsCount: 88,
		Metadata: map[string]string{
			"tier": "tier1",
		},
	}

	prompt := BuildStatePrompt(art)
	if !containsStr(prompt, "Vertical: content_ai") {
		t.Errorf("expected vertical prompt, got: %s", prompt)
	}
	if !containsStr(prompt, "Friction Indicators: [backlash, lawsuit, resigns, dispute]") {
		t.Errorf("expected friction indicators in prompt, got: %s", prompt)
	}
	if !containsStr(prompt, "Comments: 120 | Score: 450 | Retweets: 88") {
		t.Errorf("expected engagement metrics in prompt, got: %s", prompt)
	}
}

func containsStr(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > 0 && stringContains(s, substr))
}

func stringContains(s, substr string) bool {
	for i := 0; i+len(substr) <= len(s); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func TestDropGate1_DeadNoise(t *testing.T) {
	art := &db.ArticleRecord{ID: "art-1", Title: "Check out our cheap SEO services"}
	res := &FilterResult{
		SignalRole:            "discard_dead_noise",
		AudienceInterestScore: 1.8,
		StoryGravity:          1.5,
	}

	ApplyDropGates(art, res)

	if res.PassedPrefilter {
		t.Errorf("expected article to be dropped by Gate 1, but passed")
	}
	if res.DropReason != "dead_noise" {
		t.Errorf("expected drop reason 'dead_noise', got: %s", res.DropReason)
	}
}

func TestDropGate2_LowGravityLowInterest(t *testing.T) {
	art := &db.ArticleRecord{ID: "art-2", Title: "Random micro release"}
	res := &FilterResult{
		SignalRole:          "expert_insider_analysis",
		AudienceInterestPct: 15.0, // < 25.0%
		StoryGravity:        0.10, // < 0.20
	}

	ApplyDropGates(art, res)

	if res.PassedPrefilter {
		t.Errorf("expected article to be dropped by Gate 2, but passed")
	}
	if res.DropReason != "low_gravity_low_interest" {
		t.Errorf("expected drop reason 'low_gravity_low_interest', got: %s", res.DropReason)
	}

	// But if audience interest is high, it passes Gate 2
	res.AudienceInterestPct = 60.0
	ApplyDropGates(art, res)
	if !res.PassedPrefilter {
		t.Errorf("expected article to pass Gate 2 when interest is high")
	}

	// Or if gravity is high, it passes Gate 2
	res.AudienceInterestPct = 10.0
	res.StoryGravity = 0.8
	ApplyDropGates(art, res)
	if !res.PassedPrefilter {
		t.Errorf("expected article to pass Gate 2 when gravity is high")
	}
}

func TestDropGate3_ZeroOpinionDropRule(t *testing.T) {
	twelveHoursAgo := time.Now().Add(-13 * time.Hour)
	artOld := &db.ArticleRecord{
		ID:            "art-old-pr",
		Title:         "ACME Corp Announces Q3 Widget Lineup",
		PublishedAt:   &twelveHoursAgo,
		CommentsCount: 0,
	}

	resOld := &FilterResult{
		SignalRole:               "ground_truth_news",
		AudienceInterestPct:      35.0, // passes Gate 2
		StoryGravity:             0.12, // < 0.20
		HasClaimVsRealityTension: 0.05, // < 0.15
	}

	ApplyDropGates(artOld, resOld)

	if resOld.PassedPrefilter {
		t.Errorf("expected unreacted old PR to be dropped by Gate 3, but passed")
	}
	if resOld.DropReason != "zero_opinion_unreacted_pr" {
		t.Errorf("expected drop reason 'zero_opinion_unreacted_pr', got: %s", resOld.DropReason)
	}

	// FRESH article (<12h old) should NOT be dropped by Gate 3
	twoHoursAgo := time.Now().Add(-2 * time.Hour)
	artFresh := &db.ArticleRecord{
		ID:            "art-fresh-pr",
		Title:         "ACME Corp Announces Q3 Widget Lineup",
		PublishedAt:   &twoHoursAgo,
		CommentsCount: 0,
	}
	resFresh := &FilterResult{
		SignalRole:               "ground_truth_news",
		AudienceInterestPct:      35.0,
		StoryGravity:             0.12,
		HasClaimVsRealityTension: 0.05,
	}
	ApplyDropGates(artFresh, resFresh)
	if !resFresh.PassedPrefilter {
		t.Errorf("expected fresh news under 12h to pass Gate 3, but got dropped")
	}

	// Reacted article (>0 comments) should NOT be dropped by Gate 3
	artReacted := &db.ArticleRecord{
		ID:            "art-reacted-pr",
		Title:         "ACME Corp Announces Q3 Widget Lineup",
		PublishedAt:   &twelveHoursAgo,
		CommentsCount: 3,
	}
	resReacted := &FilterResult{
		SignalRole:               "ground_truth_news",
		AudienceInterestPct:      35.0,
		StoryGravity:             0.12,
		HasClaimVsRealityTension: 0.05,
	}
	ApplyDropGates(artReacted, resReacted)
	if !resReacted.PassedPrefilter {
		t.Errorf("expected news with comments to pass Gate 3, but got dropped")
	}
}

func TestJevServiceBatchEvaluation(t *testing.T) {
	mockStore := db.NewMemoryStore()

	// Insert 2 articles
	art1 := &db.ArticleRecord{
		ID:          "art-srv-1",
		Title:       "Major AI breakthrough in mathematical reasoning",
		Vertical:    "ai",
		SourceCode:  "arxiv",
		ExtractedAt: time.Now().UTC(),
	}
	art2 := &db.ArticleRecord{
		ID:          "art-srv-2",
		Title:       "Spam product advertisement",
		Vertical:    "ai",
		SourceCode:  "spam_feed",
		ExtractedAt: time.Now().UTC().Add(-time.Minute),
	}
	_, _, _ = mockStore.UpsertArticles(context.Background(), []*db.ArticleRecord{art1, art2})

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req SystemOneRequest
		_ = json.NewDecoder(r.Body).Decode(&req)

		resp := SystemOneResponse{
			Model: "jev-1.13.0",
		}
		if containsStr(req.State, "Spam product advertisement") {
			resp.Answers = map[string]AnswerItem{
				"signal_role": {
					Type:   "choice",
					Choice: "discard_dead_noise",
				},
				"story_gravity": {
					Type:  "score",
					Score: 0.0,
				},
			}
		} else {
			resp.Answers = map[string]AnswerItem{
				"signal_role": {
					Type:   "choice",
					Choice: "ground_truth_news",
				},
				"story_gravity": {
					Type:  "score",
					Score: 1.4,
				},
				"audience_interest_score": {
					Type:  "score",
					Score: 1.8,
				},
			}
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	cfg := Config{
		BaseURL:     server.URL,
		Token:       "test-tok",
		IntervalSec: 1,
		BatchSize:   10,
		Concurrency: 2,
	}
	svc := NewService(cfg, mockStore, nil)
	evaluated, passed, dropped, err := svc.EvaluateBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("EvaluateBatch failed: %v", err)
	}
	if evaluated != 2 {
		t.Fatalf("expected 2 evaluated articles, got %d", evaluated)
	}
	if passed != 1 || dropped != 1 {
		t.Errorf("expected 1 passed and 1 dropped, got %d passed, %d dropped", passed, dropped)
	}

	// Verify that 0 unevaluated articles remain
	unevaluated, err := mockStore.GetUnevaluatedArticles(context.Background(), 10)
	if err != nil {
		t.Fatalf("failed to get unevaluated articles: %v", err)
	}
	if len(unevaluated) != 0 {
		t.Errorf("expected 0 unevaluated articles, got %d", len(unevaluated))
	}

	// Verify that qualified unembedded articles has art1
	qualified, err := mockStore.GetUnembeddedQualifiedArticles(context.Background(), 10)
	if err != nil {
		t.Fatalf("failed to get qualified articles: %v", err)
	}
	if len(qualified) != 1 || qualified[0].ID != "art-srv-1" {
		t.Errorf("expected art-srv-1 in qualified items, got %v", qualified)
	}
}

func TestJevCircuitBreakerOutageAndRecovery(t *testing.T) {
	mockStore := db.NewMemoryStore()

	// Insert 4 articles
	for i := 1; i <= 4; i++ {
		_, _, _ = mockStore.UpsertArticles(context.Background(), []*db.ArticleRecord{{
			ID:          string(rune('0' + i)),
			Title:       "Article test",
			Vertical:    "tech",
			ExtractedAt: time.Now().UTC(),
		}})
	}

	var shouldFail atomic.Bool
	shouldFail.Store(true)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if shouldFail.Load() {
			w.WriteHeader(http.StatusBadGateway) // Upstream outage (e.g. 502)
			_, _ = w.Write([]byte("502 Bad Gateway"))
			return
		}

		resp := SystemOneResponse{
			Model: "jev-1.13.0",
			Answers: map[string]AnswerItem{
				"signal_role": {
					Type:   "choice",
					Choice: "ground_truth_news",
				},
				"story_gravity": {
					Type:  "score",
					Score: 1.0,
				},
				"audience_interest_score": {
					Type:  "score",
					Score: 1.5,
				},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	cfg := Config{
		BaseURL:     server.URL,
		Token:       "test-tok",
		IntervalSec: 1,
		BatchSize:   10,
		Concurrency: 2,
	}
	svc := NewService(cfg, mockStore, nil)
	// Override breaker with short backoff for testing
	svc.breaker = breaker.New(breaker.Config{
		Name:             "jev-test",
		FailureThreshold: 1,
		BaseBackoff:      50 * time.Millisecond,
		MaxBackoff:       200 * time.Millisecond,
	})

	// Step 1: Upstream is down, run batch
	_, _, _, err := svc.EvaluateBatch(context.Background(), 10)
	if err == nil {
		t.Fatalf("expected outage error, got nil")
	}

	// Verify breaker tripped to OPEN
	if svc.breaker.State() != breaker.StateOpen {
		t.Fatalf("expected breaker to be StateOpen, got %s", svc.breaker.State())
	}

	// Step 2: Next batch should immediately fail-fast without hitting server
	_, _, _, err = svc.EvaluateBatch(context.Background(), 10)
	if err == nil || !containsStr(err.Error(), "circuit breaker OPEN") {
		t.Fatalf("expected circuit breaker fail-fast error, got %v", err)
	}

	// Step 3: Upstream recovers
	shouldFail.Store(false)
	time.Sleep(70 * time.Millisecond) // Wait for initial backoff to expire

	// Step 4: Next batch should execute half-open probe and recover
	evaluated, _, _, err := svc.EvaluateBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("expected recovery batch to succeed, got %v", err)
	}
	if evaluated == 0 {
		t.Fatalf("expected evaluated articles > 0 after recovery")
	}

	// Verify breaker returned to StateClosed
	if svc.breaker.State() != breaker.StateClosed {
		t.Fatalf("expected breaker to be StateClosed after recovery, got %s", svc.breaker.State())
	}
}
