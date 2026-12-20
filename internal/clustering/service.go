package clustering

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"manger-ampere/internal/db"
	"manger-ampere/internal/monitor"
)

// ClusterEnricher defines active search enrichment capability for candidate clusters
type ClusterEnricher interface {
	EnrichCluster(ctx context.Context, cl *ClusterResult) (bool, error)
}

// Service coordinates periodic seeded radial anchor clustering and dossier staging
type Service struct {
	store    db.Store
	engine   *Engine
	cfg      Config
	logger   *slog.Logger
	mon      *monitor.Client
	enricher ClusterEnricher
	mu       sync.Mutex
}

// NewService instantiates a clustering service
func NewService(store db.Store, cfg Config, logger *slog.Logger, mon *monitor.Client) *Service {
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		store:  store,
		engine: NewEngine(cfg),
		cfg:    cfg,
		logger: logger,
		mon:    mon,
	}
}

// SetEnricher attaches an active search enricher to the clustering service
func (s *Service) SetEnricher(enricher ClusterEnricher) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.enricher = enricher
}

// SetLinker attaches an AI Arc Linker Judge to the clustering engine
func (s *Service) SetLinker(linker ArcLinker) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.engine.SetLinker(linker)
}

// RunCycle executes a single complete clustering pass
func (s *Service) RunCycle(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 1. Fetch clusterable embedded articles within active window
	articles, err := s.store.GetClusterableArticles(ctx, s.cfg.WindowHours)
	if err != nil {
		return err
	}
	if len(articles) == 0 {
		s.logger.Debug("No qualified embedded articles available for clustering")
		return nil
	}

	// 2. Fetch existing active clusters
	activeDossiers, err := s.store.GetActiveClusters(ctx, s.cfg.WindowHours)
	if err != nil {
		s.logger.Warn("Failed to fetch active clusters, proceeding with empty set", "error", err)
		activeDossiers = nil
	}

	// 3. Fetch historical narrative lifecycles for linked cluster tracking
	historicalLifecycles, err := s.store.GetHistoricalLifecycles(ctx, s.cfg.HistoricalDays)
	if err != nil {
		s.logger.Warn("Failed to fetch historical lifecycles, proceeding with empty set", "error", err)
		historicalLifecycles = nil
	}

	// 4. Execute seeded radial clustering engine with context
	clusters := s.engine.FormClustersWithContext(ctx, articles, activeDossiers, historicalLifecycles)
	if len(clusters) == 0 {
		return nil
	}

	var readyCount, staleDroppedCount, expandingCount, linkedCount, enrichedCount int

	// 5. Active Enrichment & Persist clusters and lifecycle records
	for _, cl := range clusters {
		// Active Search Enrichment for candidate clusters:
		// Gate 1: Dual Qualification Gate (Heat >= 80% and Interest >= 75%)
		// Gate 2: Solitary Seed Verification Gate (ArticleCount == 1 and [Gravity >= 0.50 or MaxInterest >= 75%])
		// Solitary candidate items mathematically cap at ~78% heat before community friction,
		// so active search is necessary to verify whether the news is corroborated or stale.
		isHeatQualified := cl.HeatScore >= s.cfg.DefaultHeatThreshold && (cl.MaxInterest >= 75.0 || cl.AvgInterest >= 75.0)
		isSolitaryCandidate := cl.ArticleCount == 1 && (cl.SeedGravity >= 0.50 || cl.MaxInterest >= 75.0)

		if s.enricher != nil && (isHeatQualified || isSolitaryCandidate) {
			if enriched, err := s.enricher.EnrichCluster(ctx, cl); err == nil && enriched {
				enrichedCount++
			} else if err != nil {
				s.logger.Warn("Active search enrichment failed for cluster", "cluster_id", cl.ClusterID, "error", err)
			}
		}

		if cl.Status == "READY_TO_SYNTHESIZE" {
			readyCount++
		} else if cl.Status == "STALE_DROPPED" {
			staleDroppedCount++
		}
		if cl.IsExpanding {
			expandingCount++
		}
		if cl.IsLinked {
			linkedCount++
		}

		partitionBytes, err := json.Marshal(cl.Partition)
		if err != nil {
			partitionBytes = []byte("{}")
		}

		commentsBytes, err := json.Marshal(cl.HydratedComments)
		if err != nil {
			commentsBytes = []byte("[]")
		}

		dossier := &db.StagedDossierRecord{
			ClusterID:               cl.ClusterID,
			SeedArticleID:           cl.SeedArticleID,
			CanonicalHeadline:       cl.CanonicalHeadline,
			Vertical:                cl.Vertical,
			DetectedArchetype:       cl.DetectedArchetype,
			HeatScore:               cl.HeatScore,
			AudienceInterestPct:     cl.AudienceInterestPct,
			MaxInterest:             cl.MaxInterest,
			AvgInterest:             cl.AvgInterest,
			ArticleCount:            cl.ArticleCount,
			CommentCount:            cl.CommentCount,
			MemberArticleIDs:        cl.MemberArticleIDs,
			MemberRecords:           partitionBytes,
			HydratedComments:        commentsBytes,
			Status:                  cl.Status,
			IsLinked:                cl.IsLinked,
			ParentClusterID:         cl.ParentClusterID,
			ParentCanonicalHeadline: cl.ParentCanonicalHeadline,
			ExternalOriginDate:      cl.ExternalOriginDate,
			ActiveCardID:            cl.ActiveCardID,
			LifecycleHorizon:        cl.LifecycleHorizon,
			StageSequence:           cl.StageSequence,
			NeedsReSynthesis:        cl.NeedsReSynthesis,
		}

		if err := s.store.SaveStagedDossier(ctx, dossier); err != nil {
			s.logger.Error("Failed to save staged dossier", "cluster_id", cl.ClusterID, "error", err)
			continue
		}

		linkedIDs := cl.LinkedClusterIDs
		if linkedIDs == nil {
			linkedIDs = []string{}
		}

		// Update or insert story lifecycle tracking record
		lifecycle := &db.StoryLifecycleRecord{
			ClusterID:                cl.ClusterID,
			AnchorArticleID:          cl.SeedArticleID,
			CanonicalHeadline:        cl.CanonicalHeadline,
			Vertical:                 cl.Vertical,
			InitialGravity:           cl.SeedGravity,
			PeakHeatScore:            cl.HeatScore,
			TotalArticlesAbsorbed:    cl.ArticleCount,
			TotalCommentsAbsorbed:    cl.CommentCount,
			WeeklySynthesisEligible:  cl.ArticleCount >= 3 || cl.HeatScore >= 65.0,
			MonthlySynthesisEligible: cl.ArticleCount >= 5 || cl.HeatScore >= 75.0,
			LinkedClusterIDs:         linkedIDs,
			Metadata: map[string]interface{}{
				"detected_archetype": cl.DetectedArchetype,
				"parent_cluster_id":  cl.ParentClusterID,
				"is_linked":          cl.IsLinked,
				"is_expanding":       cl.IsExpanding,
			},
		}

		if err := s.store.UpsertStoryLifecycle(ctx, lifecycle); err != nil {
			s.logger.Error("Failed to upsert story lifecycle", "cluster_id", cl.ClusterID, "error", err)
		}

		// If this is a narrative sequel, link it to the historical parent cluster
		if cl.IsLinked && cl.ParentClusterID != "" {
			if err := s.store.LinkClusters(ctx, cl.ParentClusterID, cl.ClusterID); err != nil {
				s.logger.Warn("Failed to link child cluster to parent lifecycle", "parent", cl.ParentClusterID, "child", cl.ClusterID, "error", err)
			}
		}
	}

	s.logger.Info("🧬 Seeded radial clustering completed",
		"total_articles", len(articles),
		"total_clusters", len(clusters),
		"ready_to_synthesize", readyCount,
		"stale_dropped", staleDroppedCount,
		"expanding_clusters", expandingCount,
		"linked_clusters", linkedCount,
		"actively_enriched", enrichedCount,
	)

	if s.mon != nil {
		s.mon.RecordClusteringCycle(len(articles), len(clusters), readyCount, expandingCount, linkedCount)
		s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("📊 [CLUSTERING SUMMARY] Total: %d clusters | Ready: %d | Stale Dropped: %d | Expanding: %d | Enriched: %d",
			len(clusters), readyCount, staleDroppedCount, expandingCount, enrichedCount))
		if intel, err := s.store.GetIntelligenceStats(ctx); err == nil {
			intel.LastClusteringAt = time.Now().UTC()
			s.mon.UpdateIntelligenceStats(intel)
		}
	}

	return nil
}

// Start begins periodic background clustering execution
func (s *Service) Start(ctx context.Context, interval time.Duration) {
	s.logger.Info("Starting Seeded Radial Clustering Background Service", "interval", interval)

	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				s.logger.Info("Seeded Radial Clustering service stopped")
				return
			case <-ticker.C:
				if err := s.RunCycle(ctx); err != nil {
					s.logger.Error("Clustering cycle execution failed", "error", err)
				}
			}
		}
	}()
}
