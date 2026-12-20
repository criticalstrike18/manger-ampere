package clustering

import (
	"time"

	"manger-ampere/internal/db"
)

// Config configures the seeded radial clustering engine and maturation gate
type Config struct {
	CosineThreshold             float64 // Default 0.85 (distance <= 0.15) for strict binding
	CosineWithEntitiesThreshold float64 // Default 0.77 (distance <= 0.23) when >= 2 entities match
	CosineReactionThreshold     float64 // Default 0.74 (distance <= 0.26) for reaction/commentary with >= 1 entity
	MinGravity                  float64 // Default 0.30 to qualify as an anchor seed
	MinInterestPct              float64 // Default 25.0% to qualify as an anchor seed
	MaturationHours             int     // Default 12 hours for discourse incubation
	FastTrackHours              int     // Default 2 hours for emergencies (gravity >= 0.85 or heat >= 90)
	DefaultHeatThreshold        float64 // Default 80.0% cultural heat
	FallbackHeatThreshold       float64 // Default 75.0% cultural heat if edition count < 5
	MinEditionCards             int     // Default 5 minimum cards
	MaxEditionCards             int     // Default 20 maximum cards
	MaxClusterSize              int     // Default 35 items per cluster
	WindowHours                 int     // Default 48 hours active clustering window
	HistoricalDays              int     // Default 30 days for linked story lifecycle tracking
}

// DefaultConfig returns production default parameters
func DefaultConfig() Config {
	return Config{
		CosineThreshold:             0.85,
		CosineWithEntitiesThreshold: 0.77,
		CosineReactionThreshold:     0.74,
		MinGravity:                  0.30,
		MinInterestPct:              25.0,
		MaturationHours:             12,
		FastTrackHours:              2,
		DefaultHeatThreshold:        80.0,
		FallbackHeatThreshold:       75.0,
		MinEditionCards:             5,
		MaxEditionCards:             20,
		MaxClusterSize:              35,
		WindowHours:                 48,
		HistoricalDays:              30,
	}
}

// ClusterMemberItem represents an absorbed article inside a cluster with its Jev epistemic metadata
type ClusterMemberItem struct {
	ArticleID           string    `json:"article_id"`
	SourceCode          string    `json:"source_code"`
	URL                 string    `json:"url"`
	Title               string    `json:"title"`
	Author              string    `json:"author"`
	Score               int64     `json:"score"`
	CommentsCount       int64     `json:"comments_count"`
	RetweetsCount       int64     `json:"retweets_count"`
	ExtractedAt         time.Time `json:"extracted_at"`
	SignalRole          string    `json:"signal_role"`
	DetectedArchetype   string    `json:"detected_archetype"`
	AudienceInterestPct float64   `json:"audience_interest_pct"`
	StoryGravity        float64   `json:"story_gravity"`
	CosineSimilarity    float64   `json:"cosine_similarity"`
	TopCommentsSummary  string    `json:"top_comments_summary,omitempty"`
}

// MemberPartition organizes cluster members by Jev epistemic roles for downstream synthesis
type MemberPartition struct {
	TradeAnchors    []*ClusterMemberItem `json:"trade_anchors"`    // ground_truth_news
	ExpertInsiders  []*ClusterMemberItem `json:"expert_insiders"`  // expert_insider_analysis
	PublicReactions []*ClusterMemberItem `json:"public_reactions"` // public_practitioner_reaction
}

// ClusterResult holds an anchor cluster and its lifecycle relationships
type ClusterResult struct {
	ClusterID           string          `json:"cluster_id"`
	SeedArticleID       string          `json:"seed_article_id"`
	CanonicalHeadline   string          `json:"canonical_headline"`
	Vertical            string          `json:"vertical"`
	DetectedArchetype   string          `json:"detected_archetype"`
	HeatScore           float64         `json:"heat_score"`
	AudienceInterestPct float64         `json:"audience_interest_pct"`
	MaxInterest         float64         `json:"max_interest"`
	AvgInterest         float64         `json:"avg_interest"`
	ArticleCount        int             `json:"article_count"`
	CommentCount        int             `json:"comment_count"`
	MemberArticleIDs    []string        `json:"member_article_ids"`
	Partition           MemberPartition `json:"partition"`
	HydratedComments    []string        `json:"hydrated_comments"`
	Status              string          `json:"status"` // STAGED, READY_TO_SYNTHESIZE, PUBLISHED, STALE_DROPPED

	// Cluster Identity & Progression Flags
	IsNew                   bool       `json:"is_new"`
	IsExpanding             bool       `json:"is_expanding"`
	IsLinked                bool       `json:"is_linked"`
	ParentClusterID         string     `json:"parent_cluster_id,omitempty"`
	ParentCanonicalHeadline string     `json:"parent_canonical_headline,omitempty"`
	ExternalOriginDate      *time.Time `json:"external_origin_date,omitempty"`
	LinkedClusterIDs        []string   `json:"linked_cluster_ids,omitempty"`
	ActiveCardID            string     `json:"active_card_id,omitempty"`
	LifecycleHorizon        string     `json:"lifecycle_horizon,omitempty"`
	StageSequence           int        `json:"stage_sequence"`
	NeedsReSynthesis        bool       `json:"needs_re_synthesis,omitempty"`

	// Anchor metadata
	SeedExtractedAt time.Time `json:"seed_extracted_at"`
	SeedGravity     float64   `json:"seed_gravity"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`

	// In-memory reference to seed article
	SeedArticle *db.ClusterableArticleRecord `json:"-"`
}
