package reranker

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strings"
	"time"

	"manger-ampere/internal/db"
)

// Reranker re-orders comment candidates by relevance and analytical depth against a story query
type Reranker interface {
	RerankComments(ctx context.Context, query string, comments []*db.CommentRecord, topK int) ([]*db.CommentRecord, error)
}

// Config defines settings for the BGE cross-encoder reranker client
type Config struct {
	ServiceURL string        // e.g. "http://localhost:8088"
	Timeout    time.Duration // HTTP timeout (default: 4s)
	Enabled    bool          // Enable BGE semantic reranking
}

// DefaultConfig provides recommended defaults
func DefaultConfig() Config {
	return Config{
		ServiceURL: "http://localhost:8088",
		Timeout:    4 * time.Second,
		Enabled:    true,
	}
}

// Client interacts with the BGE cross-encoder microservice with graceful heuristic fallback
type Client struct {
	cfg        Config
	httpClient *http.Client
	logger     *slog.Logger
}

// NewClient creates a new BGE reranker client
func NewClient(cfg Config, logger *slog.Logger) *Client {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 4 * time.Second
	}
	if cfg.ServiceURL == "" {
		cfg.ServiceURL = "http://localhost:8088"
	}
	return &Client{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: cfg.Timeout,
		},
		logger: logger,
	}
}

type rerankReq struct {
	Query     string   `json:"query"`
	Documents []string `json:"documents"`
	TopK      int      `json:"top_k"`
}

type rerankResultItem struct {
	Index    int     `json:"index"`
	Score    float64 `json:"score"`
	Document string  `json:"document"`
}

type rerankResp struct {
	Results []rerankResultItem `json:"results"`
	Model   string             `json:"model"`
}

// RerankComments scores candidate comments using the BGE cross-encoder microservice.
// If the microservice is unavailable, it gracefully degrades to substantive analytical scoring.
func (c *Client) RerankComments(ctx context.Context, query string, comments []*db.CommentRecord, topK int) ([]*db.CommentRecord, error) {
	if len(comments) == 0 {
		return nil, nil
	}
	if topK <= 0 || topK > len(comments) {
		topK = len(comments)
	}

	if !c.cfg.Enabled {
		return c.heuristicRerank(query, comments, topK), nil
	}

	// Filter out completely blank comments
	validComments := make([]*db.CommentRecord, 0, len(comments))
	docs := make([]string, 0, len(comments))
	for _, comm := range comments {
		body := strings.TrimSpace(comm.Body)
		if len(body) > 0 {
			validComments = append(validComments, comm)
			docs = append(docs, body)
		}
	}

	if len(validComments) == 0 {
		return nil, nil
	}

	reqBody, err := json.Marshal(rerankReq{
		Query:     query,
		Documents: docs,
		TopK:      topK,
	})
	if err != nil {
		c.logger.Warn("Failed to serialize rerank request, using heuristic fallback", "error", err)
		return c.heuristicRerank(query, validComments, topK), nil
	}

	endpoint := strings.TrimRight(c.cfg.ServiceURL, "/") + "/rerank"
	httpReq, err := http.NewRequestWithContext(ctx, "POST", endpoint, bytes.NewReader(reqBody))
	if err != nil {
		c.logger.Warn("Failed to build rerank HTTP request, using heuristic fallback", "error", err)
		return c.heuristicRerank(query, validComments, topK), nil
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		c.logger.Debug("BGE microservice unreachable or timed out, applying heuristic reranker", "endpoint", endpoint, "error", err)
		return c.heuristicRerank(query, validComments, topK), nil
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		c.logger.Warn("BGE microservice returned non-200, applying heuristic reranker", "status", resp.StatusCode)
		return c.heuristicRerank(query, validComments, topK), nil
	}

	var res rerankResp
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		c.logger.Warn("Failed to parse BGE response, applying heuristic reranker", "error", err)
		return c.heuristicRerank(query, validComments, topK), nil
	}

	var reranked []*db.CommentRecord
	for _, item := range res.Results {
		if item.Index >= 0 && item.Index < len(validComments) {
			reranked = append(reranked, validComments[item.Index])
		}
	}

	if len(reranked) == 0 {
		return c.heuristicRerank(query, validComments, topK), nil
	}

	c.logger.Debug("BGE semantic reranking completed successfully",
		"query", query,
		"candidates", len(validComments),
		"selected_top_k", len(reranked),
	)

	return reranked, nil
}

type scoredComment struct {
	comment *db.CommentRecord
	score   float64
}

var substantiveKeywords = []string{
	"benchmark", "latency", "cost", "pricing", "token", "architecture",
	"performance", "gpu", "memory", "cuda", "vulnerability", "exploit",
	"cve", "reproduce", "repro", "fail", "issue", "bug", "eval", "accuracy",
	"hallucination", "throughput", "parameter", "quantization", "gguf",
	"claim", "reality", "test", "measure", "verify", "downside", "pushback",
}

// heuristicRerank scores comments based on analytical substance, length, keyword presence, and score
func (c *Client) heuristicRerank(query string, comments []*db.CommentRecord, topK int) []*db.CommentRecord {
	scored := make([]scoredComment, len(comments))

	for i, comm := range comments {
		body := strings.TrimSpace(comm.Body)
		bodyLower := strings.ToLower(body)
		charLen := len(body)

		var s float64

		// 1. Substantive length scoring:
		// Penalize low-effort one-liners (< 40 chars), reward deep paragraphs (120 - 600 chars)
		if charLen < 40 {
			s -= 2.0
		} else if charLen >= 120 && charLen <= 800 {
			s += 3.0
		} else if charLen > 800 {
			s += 2.0 // Long posts have good depth but avoid runaway length
		}

		// 2. Analytical & Technical keyword bonus:
		for _, kw := range substantiveKeywords {
			if strings.Contains(bodyLower, kw) {
				s += 1.5
			}
		}

		// 3. Deliberative community score bonus: Logarithmic friction to prevent meme upvote bias
		if comm.Score > 0 {
			s += 0.4 * math.Log2(1.0+float64(comm.Score))
		}

		scored[i] = scoredComment{
			comment: comm,
			score:   s,
		}
	}

	sort.Slice(scored, func(i, j int) bool {
		return scored[i].score > scored[j].score
	})

	if topK > len(scored) {
		topK = len(scored)
	}

	out := make([]*db.CommentRecord, topK)
	for i := 0; i < topK; i++ {
		out[i] = scored[i].comment
	}

	return out
}
