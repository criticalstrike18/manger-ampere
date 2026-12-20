package embedding

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"manger-ampere/internal/db"
)

func TestPayloadBuilderAndHash(t *testing.T) {
	art := &db.QualifiedArticleRecord{
		ArticleRecord: db.ArticleRecord{
			ID:          "art_test_1",
			Vertical:    "ai,software",
			Title:       "Agentic Systems in Production",
			Summary:     "Comprehensive breakdown of autonomous software engineering agents.",
			Tags:        []string{"ai", "agents", "outage_report"},
			ExtractedAt: time.Now(),
		},
		SignalRole:               "expert_insider_analysis",
		DetectedArchetype:        "controversy_or_pushback",
		StoryGravity:             0.45,
		HasClaimVsRealityTension: 0.35,
		TopCommentsSummary:       "Engineers report significant state drift in recursive workflows.",
	}

	payload := BuildPayload(art)
	if payload == "" {
		t.Fatal("Expected non-empty payload")
	}

	if !contains(payload, "Vertical: ai,software | Archetype: controversy_or_pushback") {
		t.Errorf("Missing expected vertical/archetype line, got: %s", payload)
	}
	if !contains(payload, "Role: expert_insider_analysis | Gravity: 0.45") {
		t.Errorf("Missing expected role/gravity line, got: %s", payload)
	}
	if !contains(payload, "Title: Agentic Systems in Production") {
		t.Errorf("Missing expected title line, got: %s", payload)
	}
	if !contains(payload, "Friction:") || !contains(payload, "[claim_vs_reality_tension]") {
		t.Errorf("Missing friction tension marker, got: %s", payload)
	}
	if !contains(payload, "Discourse: Engineers report significant state drift in recursive workflows.") {
		t.Errorf("Missing discourse comments line, got: %s", payload)
	}

	hash := ComputePayloadHash(payload)
	if len(hash) != 64 {
		t.Errorf("Invalid payload hash format: %s", hash)
	}
}

func TestEmbeddingClientBatch(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/embeddings" {
			t.Errorf("Unexpected path: %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}

		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Errorf("Missing or invalid Authorization header: %s", r.Header.Get("Authorization"))
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		var req EmbeddingRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		if req.Model != "gemini-embedding-2" {
			t.Errorf("Unexpected model: %s", req.Model)
		}
		if req.Dimensions != 3072 {
			t.Errorf("Unexpected dimensions: %d", req.Dimensions)
		}

		data := make([]EmbeddingDataItem, len(req.Input))
		for i := range req.Input {
			vec := make([]float32, 3072)
			vec[0] = float32(i + 1)
			vec[3071] = 0.999
			data[i] = EmbeddingDataItem{
				Object:    "embedding",
				Index:     i,
				Embedding: vec,
			}
		}

		resp := EmbeddingResponse{
			Object: "list",
			Data:   data,
			Model:  req.Model,
			Usage: EmbeddingUsage{
				PromptTokens: len(req.Input) * 10,
				TotalTokens:  len(req.Input) * 10,
			},
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	}))
	defer mockServer.Close()

	client := NewClient(mockServer.URL, "test-token", "gemini-embedding-2", 3072, 5*time.Second)

	texts := []string{
		"Document A to embed",
		"Document B to embed",
		"Document C to embed",
	}

	vectors, err := client.EmbedBatch(context.Background(), texts)
	if err != nil {
		t.Fatalf("EmbedBatch failed: %v", err)
	}

	if len(vectors) != 3 {
		t.Fatalf("Expected 3 vectors, got %d", len(vectors))
	}

	for i, vec := range vectors {
		if len(vec) != 3072 {
			t.Fatalf("Vector %d has dimension %d, expected 3072", i, len(vec))
		}
		if vec[0] != float32(i+1) {
			t.Errorf("Vector %d first element %f != %f", i, vec[0], float32(i+1))
		}
	}
}

func TestEmbeddingServiceEndToEnd(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req EmbeddingRequest
		_ = json.NewDecoder(r.Body).Decode(&req)

		data := make([]EmbeddingDataItem, len(req.Input))
		for i := range req.Input {
			vec := make([]float32, 3072)
			vec[0] = 0.5
			data[i] = EmbeddingDataItem{
				Object:    "embedding",
				Index:     i,
				Embedding: vec,
			}
		}

		json.NewEncoder(w).Encode(EmbeddingResponse{
			Object: "list",
			Data:   data,
			Model:  "gemini-embedding-2",
		})
	}))
	defer mockServer.Close()

	store := db.NewMemoryStore()
	ctx := context.Background()

	// Seed articles and evaluations
	art1 := &db.ArticleRecord{
		ID:          "art_qual_1",
		Title:       "Breakthrough in LLM Reasoning",
		Vertical:    "ai",
		ExtractedAt: time.Now(),
	}
	art2 := &db.ArticleRecord{
		ID:          "art_qual_2",
		Title:       "Open Source Database Scaling",
		Vertical:    "database",
		ExtractedAt: time.Now(),
	}
	_, _, _ = store.UpsertArticles(ctx, []*db.ArticleRecord{art1, art2})

	// Pre-filter: art1 and art2 pass
	_ = store.UpsertJevEvaluation(ctx, &db.JevArticleEvaluation{
		ArticleID:       "art_qual_1",
		SignalRole:      "ground_truth_news",
		PassedPrefilter: true,
		StoryGravity:    0.5,
	})
	_ = store.UpsertJevEvaluation(ctx, &db.JevArticleEvaluation{
		ArticleID:       "art_qual_2",
		SignalRole:      "expert_insider_analysis",
		PassedPrefilter: true,
		StoryGravity:    0.6,
	})

	svc := NewService(Config{
		BaseURL:     mockServer.URL,
		Token:       "tok",
		Model:       "gemini-embedding-2",
		Dimensions:  3072,
		BatchSize:   10,
		IntervalSec: 1,
	}, store, nil)

	processed, err := svc.EmbedNextBatch(ctx, 10)
	if err != nil {
		t.Fatalf("EmbedNextBatch failed: %v", err)
	}

	if processed != 2 {
		t.Fatalf("Expected 2 processed articles, got %d", processed)
	}

	// Verify both articles now have embeddings and are no longer in unembedded backlog
	remaining, err := store.GetUnembeddedQualifiedArticles(ctx, 10)
	if err != nil {
		t.Fatalf("GetUnembeddedQualifiedArticles failed: %v", err)
	}
	if len(remaining) != 0 {
		t.Fatalf("Expected 0 remaining unembedded articles, got %d", len(remaining))
	}
}

func TestEmbeddingCircuitBreakerOutage(t *testing.T) {
	var callCount int32
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&callCount, 1)
		http.Error(w, "AI Router 503 Service Unavailable", http.StatusServiceUnavailable)
	}))
	defer mockServer.Close()

	store := db.NewMemoryStore()
	ctx := context.Background()

	art := &db.ArticleRecord{
		ID:          "art_outage_1",
		Title:       "Testing Outage",
		Vertical:    "test",
		ExtractedAt: time.Now(),
	}
	_, _, _ = store.UpsertArticles(ctx, []*db.ArticleRecord{art})
	_ = store.UpsertJevEvaluation(ctx, &db.JevArticleEvaluation{
		ArticleID:       "art_outage_1",
		PassedPrefilter: true,
	})

	svc := NewService(Config{
		BaseURL:   mockServer.URL,
		BatchSize: 5,
	}, store, nil)
	// Lower failure threshold for test
	svc.breaker = svc.breaker // default 3

	// Call 1: fails, breaker records failure
	_, err := svc.EmbedNextBatch(ctx, 5)
	if err == nil {
		t.Fatal("Expected error on outage")
	}

	// Call 2 & 3: fail, trips breaker
	_, _ = svc.EmbedNextBatch(ctx, 5)
	_, _ = svc.EmbedNextBatch(ctx, 5)

	// Call 4: should be rejected immediately by circuit breaker without reaching mockServer
	currCalls := atomic.LoadInt32(&callCount)
	_, err = svc.EmbedNextBatch(ctx, 5)
	if err == nil {
		t.Fatal("Expected circuit breaker open error")
	}

	if atomic.LoadInt32(&callCount) != currCalls {
		t.Errorf("Circuit breaker failed to block outbound call while OPEN")
	}
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(substr) == 0 || (len(s) > 0 && len(substr) > 0 && containsSubstr(s, substr)))
}

func containsSubstr(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
