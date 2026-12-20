package compressor

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"manger-ampere/internal/db"
)

// TestDirectPassThroughForLowVolume verifies low comment volume does not invoke LLM
func TestDirectPassThroughForLowVolume(t *testing.T) {
	ctx := context.Background()
	store := db.NewMemoryStore()

	// Ingest test comments
	articleID := "art_low_vol"
	comments := []*db.CommentRecord{
		{ID: "c1", ArticleID: articleID, Author: "dev1", Body: "This breaking change broke our CI pipeline", Score: 50},
		{ID: "c2", ArticleID: articleID, Author: "dev2", Body: "Benchmarks look solid on H100s", Score: 30},
	}
	_ = store.InsertComments(ctx, comments)

	// Create staged dossier in READY_TO_SYNTHESIZE
	originDate := time.Now().UTC().Add(-30 * 24 * time.Hour)
	dossier := &db.StagedDossierRecord{
		ClusterID:               "cluster_low_vol",
		CanonicalHeadline:       "PyTorch 2.5 Released with TorchDynamo Optimizations",
		Vertical:                "content_ai",
		DetectedArchetype:       "model_release_benchmark_breakthrough",
		HeatScore:               88.5,
		ArticleCount:            1,
		CommentCount:            2,
		MemberArticleIDs:        []string{articleID},
		Status:                  "READY_TO_SYNTHESIZE",
		IsLinked:                true,
		ParentClusterID:         "cluster_pytorch_24",
		ParentCanonicalHeadline: "PyTorch 2.4 Released",
		ExternalOriginDate:      &originDate,
	}
	_ = store.SaveStagedDossier(ctx, dossier)

	cfg := DefaultConfig()
	cfg.MinCommentsToCompress = 5 // comments count (2) <= 5 -> direct pass-through
	svc := NewService(store, nil, cfg, nil, nil)

	err := svc.RunCycle(ctx)
	if err != nil {
		t.Fatalf("RunCycle failed: %v", err)
	}

	// Verify dossier is no longer pending compression
	pending, err := store.GetDossiersPendingCompression(ctx, 10)
	if err != nil {
		t.Fatalf("GetDossiersPendingCompression failed: %v", err)
	}
	if len(pending) != 0 {
		t.Fatalf("Expected 0 pending dossiers, got %d", len(pending))
	}

	// Check stored compressed context
	dossiers, _ := store.GetStagedDossiers(ctx, "content_ai", "", 10)
	if len(dossiers) != 1 {
		t.Fatalf("Expected 1 dossier, got %d", len(dossiers))
	}

	var compCtx CompressedContext
	if err := json.Unmarshal(dossiers[0].CompressedContext, &compCtx); err != nil {
		t.Fatalf("Failed to unmarshal compressed context: %v", err)
	}

	if compCtx.OriginalCommentCount != 2 {
		t.Fatalf("Expected OriginalCommentCount 2, got %d", compCtx.OriginalCommentCount)
	}
	if len(compCtx.DebatePoints) != 2 {
		t.Fatalf("Expected 2 debate points, got %d", len(compCtx.DebatePoints))
	}
	if !compCtx.IsLinked || compCtx.ParentClusterID != "cluster_pytorch_24" || compCtx.ParentCanonicalHeadline != "PyTorch 2.4 Released" || compCtx.ExternalOriginDate == nil {
		t.Fatalf("Expected compressed context to retain lifecycle provenance, got: %+v", compCtx)
	}
}

// TestLLMCompressionMock verifies high-volume comment compression via AI Router mock
func TestLLMCompressionMock(t *testing.T) {
	mockResponse := chatCompletionResponse{
		Choices: []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		}{
			{
				Message: struct {
					Content string `json:"content"`
				}{
					Content: "```json\n{\n  \"debate_points\": [\n    {\n      \"aspect\": \"CI Pipeline Breakage\",\n      \"sentiment\": \"PUSHBACK\",\n      \"detail\": \"Deprecation of legacy export flags caused silent failure in production test suites\",\n      \"verbatim_quote\": \"This breaking change broke our CI pipeline\",\n      \"author\": \"dev1\",\n      \"relevance_score\": 0.95\n    },\n    {\n      \"aspect\": \"H100 Throughput Gains\",\n      \"sentiment\": \"BENCHMARK\",\n      \"detail\": \"Practitioners observe 23% speedup on FlashAttention kernels under heavy batching\",\n      \"verbatim_quote\": \"Benchmarks look solid on H100s with 20% lower latency\",\n      \"author\": \"dev2\",\n      \"relevance_score\": 0.92\n    }\n  ]\n}\n```",
				},
				FinishReason: "stop",
			},
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(mockResponse)
	}))
	defer server.Close()

	ctx := context.Background()
	client := NewClient(server.URL, "test-token", "gemini-4-hydrogen-medium", "gemini-4-hydrogen-low")

	comments := []*db.CommentRecord{
		{ID: "c1", Author: "dev1", Body: "This breaking change broke our CI pipeline", Score: 50},
		{ID: "c2", Author: "dev2", Body: "Benchmarks look solid on H100s with 20% lower latency", Score: 30},
	}

	points, err := client.CompressComments(ctx, "PyTorch 2.5 Released", "content_ai", "model_release", comments)
	if err != nil {
		t.Fatalf("CompressComments failed: %v", err)
	}

	if len(points) != 2 {
		t.Fatalf("Expected 2 debate points, got %d", len(points))
	}

	p1 := points[0]
	if p1.Sentiment != SentimentPushback {
		t.Errorf("Expected PUSHBACK, got %s", p1.Sentiment)
	}
	if p1.VerbatimQuote != "This breaking change broke our CI pipeline" {
		t.Errorf("Unexpected quote: %s", p1.VerbatimQuote)
	}

	p2 := points[1]
	if p2.Sentiment != SentimentBenchmark {
		t.Errorf("Expected BENCHMARK, got %s", p2.Sentiment)
	}
}

// TestModelFallbackWhenPrimaryFails verifies seamless fallback to gemini-4-hydrogen-low (and dynamic /v1/models) when primary model fails
func TestModelFallbackWhenPrimaryFails(t *testing.T) {
	primaryAttempted := false
	fallbackAttempted := false

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req chatCompletionRequest
		_ = json.NewDecoder(r.Body).Decode(&req)

		if req.Model == "gemini-4-hydrogen-medium" {
			primaryAttempted = true
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":{"message":"Failed to initialize daemon: daemon failed to initialize for model gemini-4-hydrogen-medium"}}`))
			return
		}

		if req.Model == "gemini-4-hydrogen-low" {
			fallbackAttempted = true
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(chatCompletionResponse{
				Choices: []struct {
					Message struct {
						Content string `json:"content"`
					} `json:"message"`
					FinishReason string `json:"finish_reason"`
				}{
					{
						Message: struct {
							Content string `json:"content"`
						}{
							Content: `{"debate_points":[{"aspect":"Kernel Optimization","sentiment":"BENCHMARK","detail":"Throughput improved dramatically","verbatim_quote":"2x speedup observed","author":"eng","relevance_score":0.9}]}`,
						},
						FinishReason: "stop",
					},
				},
			})
			return
		}

		http.NotFound(w, r)
	}))
	defer server.Close()

	ctx := context.Background()
	client := NewClient(server.URL, "token", "gemini-4-hydrogen-medium", "gemini-4-hydrogen-low")

	comments := []*db.CommentRecord{
		{ID: "c1", Author: "eng", Body: "2x speedup observed on large tensors", Score: 20},
	}

	points, err := client.CompressComments(ctx, "FlashKernel v3", "content_ai", "software_release", comments)
	if err != nil {
		t.Fatalf("Expected fallback to succeed, but got error: %v", err)
	}

	if !primaryAttempted {
		t.Errorf("Expected primary model to be attempted first")
	}
	if !fallbackAttempted {
		t.Errorf("Expected fallback model to be attempted when primary failed")
	}
	if len(points) != 1 {
		t.Fatalf("Expected 1 debate point from fallback, got %d", len(points))
	}
	if points[0].VerbatimQuote != "2x speedup observed" {
		t.Errorf("Unexpected quote: %s", points[0].VerbatimQuote)
	}
}

// TestEndToEndServiceWithMockLLM tests complete Service cycle with high volume comments
func TestEndToEndServiceWithMockLLM(t *testing.T) {
	mockResponse := chatCompletionResponse{
		Choices: []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		}{
			{
				Message: struct {
					Content string `json:"content"`
				}{
					Content: `{"debate_points":[{"aspect":"Pricing Shock","sentiment":"PUSHBACK","detail":"Enterprise users reporting unexpected 3x cost increase on new tier","verbatim_quote":"Our bill tripled overnight with zero warning","author":"cto_dan","relevance_score":0.98}]}`,
				},
				FinishReason: "stop",
			},
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(mockResponse)
	}))
	defer server.Close()

	ctx := context.Background()
	store := db.NewMemoryStore()

	articleID := "art_high_vol"
	for i := 0; i < 15; i++ {
		_ = store.InsertComments(ctx, []*db.CommentRecord{
			{
				ID:        fmt.Sprintf("comm_%d", i),
				ArticleID: articleID,
				Author:    fmt.Sprintf("user_%d", i),
				Body:      fmt.Sprintf("Comment number %d regarding our bill tripled overnight with zero warning", i),
				Score:     int64(100 - i),
			},
		})
	}

	dossier := &db.StagedDossierRecord{
		ClusterID:         "cluster_high_vol",
		CanonicalHeadline: "SaaS API Vendor Announces Aggressive Price Restructuring",
		Vertical:          "content_software",
		DetectedArchetype: "market_pricing_shakeup",
		HeatScore:         91.0,
		ArticleCount:      2,
		CommentCount:      15,
		MemberArticleIDs:  []string{articleID},
		Status:            "READY_TO_SYNTHESIZE",
	}
	_ = store.SaveStagedDossier(ctx, dossier)

	cfg := DefaultConfig()
	cfg.MinCommentsToCompress = 5 // 15 comments > 5 -> calls LLM
	client := NewClient(server.URL, "token", "gemini-4-hydrogen-medium", "gemini-4-hydrogen-low")
	svc := NewService(store, client, cfg, nil, nil)

	err := svc.RunCycle(ctx)
	if err != nil {
		t.Fatalf("RunCycle failed: %v", err)
	}

	// Verify compressed context persisted
	dossiers, _ := store.GetStagedDossiers(ctx, "content_software", "", 10)
	if len(dossiers) != 1 {
		t.Fatalf("Expected 1 dossier")
	}

	var compCtx CompressedContext
	if err := json.Unmarshal(dossiers[0].CompressedContext, &compCtx); err != nil {
		t.Fatalf("Failed to unmarshal compressed context: %v", err)
	}

	if compCtx.OriginalCommentCount != 15 {
		t.Errorf("Expected 15 comments, got %d", compCtx.OriginalCommentCount)
	}
	if len(compCtx.DebatePoints) != 1 {
		t.Errorf("Expected 1 debate point from mock, got %d", len(compCtx.DebatePoints))
	}
}
