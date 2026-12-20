package reranker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"manger-ampere/internal/db"
)

func TestHeuristicReranker_SurfacesSubstantiveOpinionsOverMemes(t *testing.T) {
	client := NewClient(Config{Enabled: false}, nil)

	memeComment := &db.CommentRecord{
		ID:     "c_meme",
		Author: "memer",
		Body:   "first! lol rip OpenAI lmao",
		Score:  500, // High upvotes from early posting
	}

	analyticalComment := &db.CommentRecord{
		ID:     "c_expert",
		Author: "ml_engineer",
		Body:   "I tested this on our internal H100 cluster. While the benchmark accuracy is impressive, the token latency and inference cost per million tokens are significantly higher than advertised. The architecture struggles with long context quantization.",
		Score:  3, // Low upvotes because posted 4 hours later
	}

	comments := []*db.CommentRecord{memeComment, analyticalComment}

	reranked, err := client.RerankComments(context.Background(), "OpenAI releases new reasoning model", comments, 2)
	if err != nil {
		t.Fatalf("RerankComments failed: %v", err)
	}

	if len(reranked) != 2 {
		t.Fatalf("Expected 2 reranked comments, got %d", len(reranked))
	}

	if reranked[0].ID != "c_expert" {
		t.Fatalf("Expected analytical comment to be ranked #1, but got %s (body: %s)", reranked[0].ID, reranked[0].Body)
	}
}

func TestBGEReranker_MockServerSuccessAndFallback(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rerank" {
			http.NotFound(w, r)
			return
		}

		var req rerankReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		resp := rerankResp{
			Model: "BAAI/bge-reranker-base",
			Results: []rerankResultItem{
				{Index: 1, Score: 0.95, Document: req.Documents[1]},
				{Index: 0, Score: 0.12, Document: req.Documents[0]},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	client := NewClient(Config{
		ServiceURL: server.URL,
		Timeout:    2 * time.Second,
		Enabled:    true,
	}, nil)

	c1 := &db.CommentRecord{ID: "c1", Body: "Comment 1"}
	c2 := &db.CommentRecord{ID: "c2", Body: "Comment 2 with high relevance"}

	reranked, err := client.RerankComments(context.Background(), "Test query", []*db.CommentRecord{c1, c2}, 2)
	if err != nil {
		t.Fatalf("RerankComments failed: %v", err)
	}

	if reranked[0].ID != "c2" {
		t.Fatalf("Expected c2 to be ranked first by BGE mock, got %s", reranked[0].ID)
	}
}
