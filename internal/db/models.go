package db

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

const (
	HorizonSignal = "signal"
	HorizonRipple = "ripple"
	HorizonImpact = "impact"

	// Aliases
	HorizonBreaking = "breaking"
	HorizonUpdate1  = "update1"
	HorizonUpdate2  = "update2"
)

type Source struct {
	ID                   int        `json:"id"`
	SourceCode           string     `json:"source_code"`
	Vertical             string     `json:"vertical"`
	Target               string     `json:"target"`
	Name                 string     `json:"name"`
	CheckIntervalSeconds int        `json:"check_interval_seconds"`
	RateDelayMs          int        `json:"rate_delay_ms"`
	Priority             int        `json:"priority"`
	LastSeenID           string     `json:"last_seen_id"`
	SinceTimestamp       int64      `json:"since_timestamp"`
	ETag                 string     `json:"etag"`
	LastModified         string     `json:"last_modified"`
	LastScrapedAt        *time.Time `json:"last_scraped_at"`
	IsActive             bool       `json:"is_active"`
}

type QueueTask struct {
	ID             uuid.UUID  `json:"id"`
	SourceID       int        `json:"source_id"`
	SourceCode     string     `json:"source_code"`
	Vertical       string     `json:"vertical"`
	Target         string     `json:"target"`
	MaxItems       int        `json:"max_items"`
	RateDelayMs    int        `json:"rate_delay_ms"`
	Priority       int        `json:"priority"`
	Status         string     `json:"status"` // READY, LEASED, COMPLETED, COOLDOWN, FAILED
	LeasedToNodeID string     `json:"leased_to_node_id"`
	LeaseExpiresAt *time.Time `json:"lease_expires_at"`
	RetryCount     int        `json:"retry_count"`
	CooldownUntil  *time.Time `json:"cooldown_until"`
	CreatedAt      time.Time  `json:"created_at"`
	CompletedAt    *time.Time `json:"completed_at"`

	// Watermarks attached from Source at lease time
	LastSeenID     string `json:"last_seen_id"`
	SinceTimestamp int64  `json:"since_timestamp"`
	ETag           string `json:"etag"`
	LastModified   string `json:"last_modified"`
}

type ArticleRecord struct {
	ID            string            `json:"id"`
	SourceCode    string            `json:"source_code"`
	Vertical      string            `json:"vertical"`
	Title         string            `json:"title"`
	URL           string            `json:"url"`
	Author        string            `json:"author"`
	PublishedAt   *time.Time        `json:"published_at"`
	Summary       string            `json:"summary"`
	Content       string            `json:"content"`
	Score         int64             `json:"score"`
	CommentsCount int64             `json:"comments_count"`
	RetweetsCount int64             `json:"retweets_count"`
	Tags          []string          `json:"tags"`
	Metadata      map[string]string `json:"metadata"`
	ExtractedAt   time.Time         `json:"extracted_at"`
	Embedding     []float32         `json:"embedding,omitempty"`
}

type CommentRecord struct {
	ID          string     `json:"id"`
	ArticleID   string     `json:"article_id"`
	Author      string     `json:"author"`
	Body        string     `json:"body"`
	Score       int64      `json:"score"`
	PublishedAt *time.Time `json:"published_at"`
	ExtractedAt time.Time  `json:"extracted_at"`
}

// JevArticleEvaluation captures TypeSafe Jev System One epistemic scoring (Phase 4)
type JevArticleEvaluation struct {
	ArticleID                string                 `json:"article_id"`
	SignalRole               string                 `json:"signal_role"` // ground_truth_news, expert_insider_analysis, public_practitioner_reaction, discard_dead_noise
	DetectedArchetype        string                 `json:"detected_archetype"`
	AudienceInterestScore    float64                `json:"audience_interest_score"` // 0.0 - 2.0
	AudienceInterestPct      float64                `json:"audience_interest_pct"`   // 0.0 - 100.0%
	StoryGravity             float64                `json:"story_gravity"`           // 0.0 - 2.0
	HasClaimVsRealityTension float64                `json:"has_claim_vs_reality_tension"`
	PassedPrefilter          bool                   `json:"passed_prefilter"`
	DropReason               string                 `json:"drop_reason,omitempty"`
	RawResponse              map[string]interface{} `json:"raw_response,omitempty"`
	EvaluatedAt              time.Time              `json:"evaluated_at"`
}

// JevEvaluationRecord is an alias for JevArticleEvaluation
type JevEvaluationRecord = JevArticleEvaluation

// QualifiedArticleRecord represents an article that passed Jev pre-filtering, enriched with Jev metrics & top comments (Phase 5)
type QualifiedArticleRecord struct {
	ArticleRecord
	SignalRole               string  `json:"signal_role"`
	DetectedArchetype        string  `json:"detected_archetype"`
	StoryGravity             float64 `json:"story_gravity"`
	HasClaimVsRealityTension float64 `json:"has_claim_vs_reality_tension"`
	TopCommentsSummary       string  `json:"top_comments_summary"`
}

// ArticleEmbeddingRecord stores 3072d gemini-embedding-2 dense vectors
type ArticleEmbeddingRecord struct {
	ArticleID   string    `json:"article_id"`
	Embedding   []float32 `json:"embedding"`
	Model       string    `json:"model"`
	PayloadHash string    `json:"payload_hash,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// StagedDossierRecord represents an anchor cluster staged for harness synthesis (Phase 6 & 7 / Step 1)
type StagedDossierRecord struct {
	ID                      uuid.UUID       `json:"id"`
	ClusterID               string          `json:"cluster_id"`
	SeedArticleID           string          `json:"seed_article_id,omitempty"`
	CanonicalHeadline       string          `json:"canonical_headline"`
	Vertical                string          `json:"vertical"`
	DetectedArchetype       string          `json:"detected_archetype"`
	HeatScore               float64         `json:"heat_score"`
	AudienceInterestPct     float64         `json:"audience_interest_pct"`
	MaxInterest             float64         `json:"max_interest"`
	AvgInterest             float64         `json:"avg_interest"`
	ArticleCount            int             `json:"article_count"`
	CommentCount            int             `json:"comment_count"`
	MemberArticleIDs        []string        `json:"member_article_ids"`
	MemberRecords           json.RawMessage `json:"member_records"`
	HydratedComments        json.RawMessage `json:"hydrated_comments"`
	CompressedContext       json.RawMessage `json:"compressed_context,omitempty"`
	CompressedAt            *time.Time      `json:"compressed_at,omitempty"`
	Status                  string          `json:"status"` // STAGED, READY_TO_SYNTHESIZE, IN_PROGRESS, SYNTHESIZED, PUBLISHED, FAILED
	IsLinked                bool            `json:"is_linked"`
	ParentClusterID         string          `json:"parent_cluster_id,omitempty"`
	ParentCanonicalHeadline string          `json:"parent_canonical_headline,omitempty"`
	ExternalOriginDate      *time.Time      `json:"external_origin_date,omitempty"`
	ActiveCardID            string          `json:"active_card_id,omitempty"`
	LifecycleHorizon        string          `json:"lifecycle_horizon,omitempty"` // breaking, update1, update2
	StageSequence           int             `json:"stage_sequence"`              // 0 = breaking, 1 = update1, 2 = update2
	NeedsReSynthesis        bool            `json:"needs_re_synthesis,omitempty"`
	CreatedAt               time.Time       `json:"created_at"`
	UpdatedAt               time.Time       `json:"updated_at"`
}

// StoryLifecycleRecord tracks historical narratives for weekly/monthly memory (Section 5)
type StoryLifecycleRecord struct {
	ID                       uuid.UUID              `json:"id"`
	ClusterID                string                 `json:"cluster_id"`
	AnchorArticleID          string                 `json:"anchor_article_id"`
	CanonicalHeadline        string                 `json:"canonical_headline"`
	Vertical                 string                 `json:"vertical"`
	InitialGravity           float64                `json:"initial_gravity"`
	PeakHeatScore            float64                `json:"peak_heat_score"`
	FirstSeenAt              time.Time              `json:"first_seen_at"`
	LastActivityAt           time.Time              `json:"last_activity_at"`
	TotalArticlesAbsorbed    int                    `json:"total_articles_absorbed"`
	TotalCommentsAbsorbed    int                    `json:"total_comments_absorbed"`
	WeeklySynthesisEligible  bool                   `json:"weekly_synthesis_eligible"`
	MonthlySynthesisEligible bool                   `json:"monthly_synthesis_eligible"`
	LinkedClusterIDs         []string               `json:"linked_cluster_ids"`
	LastSynthesizedAt        *time.Time             `json:"last_synthesized_at,omitempty"`
	StoryID                  string                 `json:"story_id,omitempty"`
	HasBreakingCard          bool                   `json:"has_breaking_card"`
	BreakingCardID           string                 `json:"breaking_card_id,omitempty"`
	BreakingSynthesizedAt    *time.Time             `json:"breaking_synthesized_at,omitempty"`
	HasWeek1Card             bool                   `json:"has_week1_card"`
	Week1CardID              string                 `json:"week1_card_id,omitempty"`
	Week1SynthesizedAt       *time.Time             `json:"week1_synthesized_at,omitempty"`
	HasMonth1Card            bool                   `json:"has_month1_card"`
	Month1CardID             string                 `json:"month1_card_id,omitempty"`
	Month1SynthesizedAt      *time.Time             `json:"month1_synthesized_at,omitempty"`
	IsFinalOutcome           bool                   `json:"is_final_outcome"`
	Metadata                 map[string]interface{} `json:"metadata,omitempty"`
	CreatedAt                time.Time              `json:"created_at"`
	UpdatedAt                time.Time              `json:"updated_at"`
}

// PerspectiveTriadPayload represents the 3-pillar perspectives in Mode 2
type PerspectiveTriadPayload struct {
	TradeAnchor        []string `json:"trade_anchor"`
	ExpertInsider      []string `json:"expert_insider"`
	PublicPractitioner []string `json:"public_practitioner"`
}

// Mode1Payload matches Mode1QuickRead in apps/intelligence-cards-web
type Mode1Payload struct {
	Headline            string   `json:"headline"`
	KeyTakeaways        []string `json:"key_takeaways"`
	ExecutiveTakeaways  []string `json:"executive_takeaways,omitempty"`
	ConsensusDelta      string   `json:"consensus_delta,omitempty"`
	CulturalHeatScore   float64  `json:"cultural_heat_score,omitempty"`
	AudienceInterestPct int      `json:"audience_interest_pct,omitempty"`
}

// Mode2Payload matches Mode2DeepAnalyticalDossier in apps/intelligence-cards-web
type Mode2Payload struct {
	Headline         string                  `json:"headline"`
	KeyTakeaways     []string                `json:"key_takeaways"`
	PerspectiveTriad PerspectiveTriadPayload `json:"perspective_triad"`
	StrategicContext string                  `json:"strategic_context"`
	DownstreamImpact string                  `json:"downstream_impact"`
}

// FrontendServingMetricsPayload matches FrontendServingMetrics in apps/intelligence-cards-web
type FrontendServingMetricsPayload struct {
	CulturalHeatScore   float64 `json:"cultural_heat_score"`
	AudienceInterestPct int     `json:"audience_interest_pct"`
	ConsensusDelta      string  `json:"consensus_delta"`
	LifecycleHorizon    string  `json:"lifecycle_horizon"`
}

// IntelligenceCardRecord represents a finalized Dual-Mode Intelligence Card stored in DB
type IntelligenceCardRecord struct {
	ID                     uuid.UUID       `json:"id"`
	CardID                 string          `json:"card_id"`
	StoryID                string          `json:"story_id"`
	ClusterID              string          `json:"cluster_id"`
	LifecycleHorizon       string          `json:"lifecycle_horizon"` // breaking, update1, update2
	StageSequence          int             `json:"stage_sequence"`    // 0 = breaking, 1 = update1, 2 = update2
	IsFinalOutcome         bool            `json:"is_final_outcome"`
	CanonicalHeadline      string          `json:"canonical_headline"`
	PolishedHeadline       string          `json:"polished_headline"`
	Vertical               string          `json:"vertical"`
	Archetype              string          `json:"archetype"`
	Category               string          `json:"category"`
	LeadAuthor             string          `json:"lead_author,omitempty"`
	LeadURL                string          `json:"lead_url,omitempty"`
	TotalClusterItems      int             `json:"total_cluster_items"`
	TotalClusterComments   int             `json:"total_cluster_comments"`
	Rank                   int             `json:"rank"`
	CulturalHeatScore      float64         `json:"cultural_heat_score"`
	AudienceInterestPct    int             `json:"audience_interest_pct"`
	ConsensusDelta         string          `json:"consensus_delta"`
	Mode1QuickRead         json.RawMessage `json:"mode_1_quick_read"`
	Mode2DeepDossier       json.RawMessage `json:"mode_2_deep_analytical_dossier"`
	FrontendServingMetrics json.RawMessage `json:"frontend_serving_metrics"`
	RunID                  string          `json:"run_id,omitempty"`
	Status                 string          `json:"status"` // SYNTHESIZED, PUBLISHED, FAILED, ARCHIVED
	SynthesizedAt          time.Time       `json:"synthesized_at"`
	PublishedAt            *time.Time      `json:"published_at,omitempty"`
	CreatedAt              time.Time       `json:"created_at"`
	UpdatedAt              time.Time       `json:"updated_at"`
}

// ClusterableArticleRecord represents an enriched, embedded article ready for seeded radial clustering (Phase 6)
type ClusterableArticleRecord struct {
	ID                       string    `json:"id"`
	SourceCode               string    `json:"source_code"`
	Vertical                 string    `json:"vertical"`
	Title                    string    `json:"title"`
	URL                      string    `json:"url"`
	Author                   string    `json:"author"`
	Content                  string    `json:"content"`
	Score                    int64     `json:"score"`
	CommentsCount            int64     `json:"comments_count"`
	RetweetsCount            int64     `json:"retweets_count"`
	ExtractedAt              time.Time `json:"extracted_at"`
	SignalRole               string    `json:"signal_role"`
	DetectedArchetype        string    `json:"detected_archetype"`
	AudienceInterestScore    float64   `json:"audience_interest_score"`
	AudienceInterestPct      float64   `json:"audience_interest_pct"`
	StoryGravity             float64   `json:"story_gravity"`
	HasClaimVsRealityTension float64   `json:"has_claim_vs_reality_tension"`
	TopCommentsSummary       string    `json:"top_comments_summary"`
	Tier                     string    `json:"tier"`
	Embedding                []float32 `json:"embedding"`
}
