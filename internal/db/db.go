package db

import (
	"context"
	"time"

	"github.com/google/uuid"
	"manger-ampere/internal/monitor"
)

type SourceWatermark struct {
	LastSeenID     string
	SinceTimestamp int64
	ETag           string
	LastModified   string
}

// Store defines all database and queue operations for Ampere Manager
type Store interface {
	Close() error

	// Startup & Maintenance
	EnsureSchema(ctx context.Context) error
	ReconcileStartupQueue(ctx context.Context) error
	SyncSources(ctx context.Context, sources []Source) error
	GetActiveSources(ctx context.Context) ([]Source, error)
	EnqueueDueSources(ctx context.Context) (int, error)
	GetDueTwitterSources(ctx context.Context) ([]Source, error)
	TouchSource(ctx context.Context, sourceID int, sinceTimestamp int64) error
	EnqueueSource(ctx context.Context, source Source) error
	EnqueueAdaptiveSources(ctx context.Context, limit int) (int, error)
	EnqueueDynamicTask(ctx context.Context, sourceCode, vertical, target string, priority, maxItems, rateDelayMs int) error
	ReapExpiredLeases(ctx context.Context) (int, error)
	PruneCompletedQueue(ctx context.Context, olderThan time.Duration) (int64, error)

	// Queue Operations (ACID with SKIP LOCKED)
	LeaseNextTask(ctx context.Context, nodeID string, ineligibleSources []string, leaseDuration time.Duration) (*QueueTask, error)
	LeaseNextTwitterTask(ctx context.Context, nodeID string, leaseDuration time.Duration) (*QueueTask, error)
	CompleteTask(ctx context.Context, taskID uuid.UUID, sourceID int, watermarks SourceWatermark) error
	CooldownTask(ctx context.Context, taskID uuid.UUID, cooldownDuration time.Duration) error
	RequeueUnfinished(ctx context.Context, parentTask *QueueTask, uncompletedURLs []string) error

	// Ingestion & Resolution
	ResolveVertical(ctx context.Context, taskID uuid.UUID, sourceCode, target string) string
	UpsertArticles(ctx context.Context, articles []*ArticleRecord) (newCount int, updatedCount int, err error)
	InsertComments(ctx context.Context, comments []*CommentRecord) error
	GetCommentsForArticles(ctx context.Context, articleIDs []string, limit int) ([]*CommentRecord, error)

	// Intelligence Pipeline: Phase 4 Jev Epistemic Pre-Filter
	UpsertJevEvaluation(ctx context.Context, eval *JevArticleEvaluation) error
	GetUnevaluatedArticles(ctx context.Context, limit int) ([]*ArticleRecord, error)

	// Intelligence Pipeline: Phase 5 Dense Semantic Embeddings (3072d)
	SaveArticleEmbedding(ctx context.Context, emb *ArticleEmbeddingRecord) error
	SaveArticleEmbeddingsBatch(ctx context.Context, embs []*ArticleEmbeddingRecord) error
	GetUnembeddedQualifiedArticles(ctx context.Context, limit int) ([]*QualifiedArticleRecord, error)

	// Intelligence Pipeline: Phase 6 & 7 Staging Dossiers & Section 5 Lifecycle
	SaveStagedDossier(ctx context.Context, dossier *StagedDossierRecord) error
	GetStagedDossiers(ctx context.Context, vertical, status string, limit int) ([]*StagedDossierRecord, error)
	GetActiveClusters(ctx context.Context, windowHours int) ([]*StagedDossierRecord, error)
	GetClusterableArticles(ctx context.Context, windowHours int) ([]*ClusterableArticleRecord, error)
	GetHistoricalLifecycles(ctx context.Context, windowDays int) ([]*StoryLifecycleRecord, error)
	UpsertStoryLifecycle(ctx context.Context, lifecycle *StoryLifecycleRecord) error
	LinkClusters(ctx context.Context, parentClusterID, childClusterID string) error
	GetDossiersPendingCompression(ctx context.Context, limit int) ([]*StagedDossierRecord, error)
	SaveCompressedContext(ctx context.Context, clusterID string, compressedContext []byte) error
	GetDossiersPendingSynthesis(ctx context.Context, limit int) ([]*StagedDossierRecord, error)

	// Intelligence Pipeline: Phase 8 Dual-Mode Cards & Lifecycle Horizons
	GetArticlesByIDs(ctx context.Context, ids []string) ([]*ArticleRecord, error)
	SaveIntelligenceCard(ctx context.Context, card *IntelligenceCardRecord) error
	GetIntelligenceCard(ctx context.Context, cardID string) (*IntelligenceCardRecord, error)
	GetCardsByStoryID(ctx context.Context, storyID string) ([]*IntelligenceCardRecord, error)
	GetUnpublishedCards(ctx context.Context, limit int) ([]*IntelligenceCardRecord, error)
	MarkCardsPublished(ctx context.Context, cardIDs []string, runID string) error
	ExpireStaleUnpublishedCards(ctx context.Context, maxAge time.Duration) (int64, error)
	GetEligibleRetrospectiveLifecycles(ctx context.Context, horizon string) ([]*StoryLifecycleRecord, error)

	// Telemetry Metrics
	GetStats(ctx context.Context) (monitor.DatabaseStats, error)
	GetQueueCounts(ctx context.Context) (pending, inProgress, failed int, err error)
	GetDetailedQueueCounts(ctx context.Context) (regularPending, discoveryPending, inProgress, failed int, err error)
	GetTopQueueItems(ctx context.Context, limit int) ([]monitor.LiveQueueItem, error)
	GetColdCatalogStats(ctx context.Context) (articlesByPlatform map[string]int64, tableSizes map[string]float64, twAccounts []monitor.TwitterAccountStats, err error)
	GetIntelligenceStats(ctx context.Context) (monitor.IntelligenceStats, error)
	GetClusterTelemetry(ctx context.Context) (*monitor.ClusterTelemetry, error)
}
