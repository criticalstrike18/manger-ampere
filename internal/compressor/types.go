package compressor

import (
	"time"
)

// Sentiment categories for community practitioner reactions
const (
	SentimentPraise     = "PRAISE"
	SentimentPushback   = "PUSHBACK"
	SentimentBenchmark  = "BENCHMARK"
	SentimentContrarian = "CONTRARIAN"
)

// DebatePoint represents a substantive, quote-anchored community debate point
type DebatePoint struct {
	Aspect         string  `json:"aspect"`          // Specific topic or feature discussed (e.g. "File Deletion Rate", "Cost Spike")
	Sentiment      string  `json:"sentiment"`       // PRAISE, PUSHBACK, BENCHMARK, CONTRARIAN
	Detail         string  `json:"detail"`          // Concise technical reasoning and practitioner context (15-25 words)
	VerbatimQuote  string  `json:"verbatim_quote"`  // Direct verbatim quote from the comments
	Author         string  `json:"author,omitempty"` // Commenter handle/author
	RelevanceScore float64 `json:"relevance_score"` // 0.0 - 1.0 relevance to seed headline
}

// CompressedContext represents the distilled practitioner signal stored in staged_dossiers
type CompressedContext struct {
	ClusterID               string        `json:"cluster_id"`
	CanonicalHeadline       string        `json:"canonical_headline"`
	Vertical                string        `json:"vertical"`
	DetectedArchetype       string        `json:"detected_archetype"`
	IsLinked                bool          `json:"is_linked,omitempty"`
	ParentClusterID         string        `json:"parent_cluster_id,omitempty"`
	ParentCanonicalHeadline string        `json:"parent_canonical_headline,omitempty"`
	ExternalOriginDate      *time.Time    `json:"external_origin_date,omitempty"`
	OriginalCommentCount    int           `json:"original_comment_count"`
	CompressedPointCount    int           `json:"compressed_point_count"`
	DebatePoints            []DebatePoint `json:"debate_points"`
	CompressionModel        string        `json:"compression_model,omitempty"`
	CompressedAt            time.Time     `json:"compressed_at"`
	CompressionDurationMs   int64         `json:"compression_duration_ms"`
}

// Config controls candidate compression behavior
type Config struct {
	Enabled               bool
	BaseURL               string        // e.g. "https://your-ai-gateway.example"
	Token                 string        // Bearer token for AI Router
	Model                 string        // primary: "gemini-4-hydrogen-medium"
	FallbackModel         string        // fallback: "gemini-4-hydrogen-low"
	IntervalSec           int           // default: 60
	BatchSize             int           // default: 5
	MinCommentsToCompress int           // default: 10 (below this, format directly without LLM)
	MaxInputComments      int           // default: 40 (top comments passed to compression prompt)
	CandidatePoolLimit    int           // default: 150 (initial candidate comments fetched for reranking)
	BGEURL                string        // default: "http://localhost:8088"
	EnableBGERerank       bool          // default: true
}

// DefaultConfig returns recommended production defaults
func DefaultConfig() Config {
	return Config{
		Enabled:               true,
		BaseURL:               "",
		Model:                 "gemini-4-hydrogen-medium",
		FallbackModel:         "gemini-4-hydrogen-low",
		IntervalSec:           60,
		BatchSize:             5,
		MinCommentsToCompress: 10,
		MaxInputComments:      40,
		CandidatePoolLimit:    150,
		BGEURL:                "http://localhost:8088",
		EnableBGERerank:       true,
	}
}
