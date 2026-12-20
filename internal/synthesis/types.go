package synthesis

import (
	"context"

	"manger-ampere/internal/compressor"
	"manger-ampere/internal/db"
)

// Config holds runtime options for the automated synthesis harness
type Config struct {
	BaseURL                string
	Token                  string
	TradeModel             string
	TradeFallbackModel     string
	ExpertModel            string
	ExpertFallbackModel    string
	SynthesisModel         string
	SynthesisFallbackModel string
	IntervalSec            int
	BatchSize              int
	CardExpirationHours    int
}

// DefaultConfig provides production default synthesis settings
func DefaultConfig() Config {
	return Config{
		BaseURL:                "",
		TradeModel:             "gemini-4-hydrogen-medium",
		TradeFallbackModel:     "gemini-4-hydrogen-low",
		ExpertModel:            "gemini-4-hydrogen-medium",
		ExpertFallbackModel:    "gemini-4-hydrogen-low",
		SynthesisModel:         "gemini-4-hydrogen-medium",
		SynthesisFallbackModel: "gemini-4-hydrogen-low",
		IntervalSec:            60,
		BatchSize:              5,
		CardExpirationHours:    24,
	}
}

// TradeAnchorFact represents a single verified fact point from trade anchors
type TradeAnchorFact struct {
	Category string `json:"category"` // FINANCIAL | CONTRACT_POLICY | TIMELINE | OPERATIONAL
	Tag      string `json:"tag"`      // UPPERCASE SHORT LABEL
	Point    string `json:"point"`    // Concise declarative factual statement (10-20 words)
}

// TradeAnchorResult holds the parsed output of Step 3
type TradeAnchorResult struct {
	CardTitle         string            `json:"card_title"`
	TradeAnchorPoints []TradeAnchorFact `json:"trade_anchor_points"`
}

// ExpertInsiderResult holds the parsed output of Step 4
type ExpertInsiderResult struct {
	ExpertInsiderPoints []string `json:"expert_insider_points"`
}

// MasterEditorialOutput matches the required output of Step 5
type MasterEditorialOutput struct {
	Vertical       string                  `json:"vertical"`
	Archetype      string                  `json:"archetype"`
	ConsensusDelta string                  `json:"consensus_delta,omitempty"`
	Mode1QuickRead db.Mode1Payload         `json:"mode_1_quick_read"`
	Mode2Deep      db.Mode2Payload         `json:"mode_2_deep_analytical_dossier"`
}

// MemberPartitionPayload maps the JSON stored in StagedDossierRecord.MemberRecords
type MemberPartitionPayload struct {
	TradeAnchors    []MemberArticleSummary `json:"trade_anchors"`
	ExpertInsiders  []MemberArticleSummary `json:"expert_insiders"`
	PublicReactions []MemberArticleSummary `json:"public_reactions"`
}

// MemberArticleSummary captures essential article fields for synthesis prompt assembly
type MemberArticleSummary struct {
	ArticleID           string    `json:"article_id"`
	SourceCode          string    `json:"source_code"`
	URL                 string    `json:"url"`
	Title               string    `json:"title"`
	Author              string    `json:"author"`
	Score               int64     `json:"score"`
	CommentsCount       int64     `json:"comments_count"`
	SignalRole          string    `json:"signal_role"`
	DetectedArchetype   string    `json:"detected_archetype"`
	AudienceInterestPct float64   `json:"audience_interest_pct"`
	StoryGravity        float64   `json:"story_gravity"`
	Content             string    `json:"content,omitempty"`
}

// Synthesizer defines the interface for executing the multi-model generation harness
type Synthesizer interface {
	SynthesizeTradeAnchors(ctx context.Context, headline, vertical string, articles []MemberArticleSummary) (*TradeAnchorResult, error)
	SynthesizeExpertInsider(ctx context.Context, headline, vertical string, tradeFacts []TradeAnchorFact, articles []MemberArticleSummary) (*ExpertInsiderResult, error)
	SynthesizeMasterCard(ctx context.Context, headline, vertical, archetype string, heat, interest float64, debatePoints []compressor.DebatePoint, tradeFacts []TradeAnchorFact, expertPoints []string) (*MasterEditorialOutput, error)
}
