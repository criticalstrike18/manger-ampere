package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"manger-ampere/config"
	"manger-ampere/internal/clustering"
	"manger-ampere/internal/jev"
)

type dossierItem struct {
	id                string
	clusterID         string
	canonicalHeadline string
	vertical          string
	createdAt         time.Time
}

type lifecycleItem struct {
	clusterID         string
	canonicalHeadline string
	vertical          string
	firstSeenAt       time.Time
	entities          []string
}

func main() {
	ctx := context.Background()
	logger := slog.Default()

	cfg := config.Load()
	logger.Info("Starting Retroactive AI Arc Linker Migration",
		"database_url", cfg.DatabaseURL,
		"airouter_url", cfg.AIRouterURL,
		"primary_model", cfg.ArcLinkerModel,
		"fallback_model", cfg.ArcLinkerFallbackModel,
	)

	// 1. Connect to PostgreSQL
	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("Failed to connect to PostgreSQL", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	// 2. Fetch unlinked staged dossiers
	dossierRows, err := pool.Query(ctx, `
		SELECT id, cluster_id, canonical_headline, vertical, created_at
		FROM staged_dossiers
		WHERE is_linked = FALSE AND status NOT IN ('PUBLISHED', 'STALE_DROPPED')
		ORDER BY created_at ASC;
	`)
	if err != nil {
		logger.Error("Failed to query staged dossiers", "error", err)
		os.Exit(1)
	}
	defer dossierRows.Close()

	var dossiers []dossierItem
	for dossierRows.Next() {
		var d dossierItem
		if err := dossierRows.Scan(&d.id, &d.clusterID, &d.canonicalHeadline, &d.vertical, &d.createdAt); err != nil {
			logger.Error("Failed to scan dossier row", "error", err)
			continue
		}
		dossiers = append(dossiers, d)
	}
	dossierRows.Close()

	logger.Info("Fetched unlinked dossiers for evaluation", "count", len(dossiers))

	// 3. Fetch historical lifecycles
	histRows, err := pool.Query(ctx, `
		SELECT cluster_id, canonical_headline, vertical, first_seen_at
		FROM story_lifecycle_tracking
		ORDER BY first_seen_at ASC;
	`)
	if err != nil {
		logger.Error("Failed to query story lifecycle tracking", "error", err)
		os.Exit(1)
	}
	defer histRows.Close()

	var lifecycles []lifecycleItem
	for histRows.Next() {
		var h lifecycleItem
		if err := histRows.Scan(&h.clusterID, &h.canonicalHeadline, &h.vertical, &h.firstSeenAt); err != nil {
			logger.Error("Failed to scan lifecycle row", "error", err)
			continue
		}
		h.vertical = jev.ResolveVerticalFromArchetype(h.vertical, "", h.canonicalHeadline)
		h.entities = clustering.ExtractNamedEntities(h.canonicalHeadline)
		lifecycles = append(lifecycles, h)
	}
	histRows.Close()

	logger.Info("Fetched historical lifecycles for comparison", "count", len(lifecycles))

	// 4. Initialize AIRouter Arc Linker
	linker := clustering.NewAIRouterArcLinker(
		cfg.AIRouterURL,
		cfg.AIRouterToken,
		cfg.ArcLinkerModel,
		cfg.ArcLinkerFallbackModel,
		logger,
	)

	// 5. Evaluate and link
	var stage1Evaluated int
	var stage2Called int
	var totalLinked int

	for i, d := range dossiers {
		candVert := jev.ResolveVerticalFromArchetype(d.vertical, "", d.canonicalHeadline)
		candEntities := clustering.ExtractNamedEntities(d.canonicalHeadline)

		if (i+1)%50 == 0 || i == len(dossiers)-1 {
			logger.Info("Progress",
				"processed", i+1,
				"total", len(dossiers),
				"stage2_calls", stage2Called,
				"linked", totalLinked,
			)
		}

		for _, h := range lifecycles {
			if h.clusterID == d.clusterID {
				continue
			}
			if h.vertical != candVert {
				continue
			}
			// Historical arc should precede candidate
			if h.firstSeenAt.After(d.createdAt) {
				continue
			}

			stage1Evaluated++
			overlap := clustering.EntityOverlapCount(h.entities, candEntities)
			if overlap < 2 {
				continue
			}

			// Stage 2: AI Arc Linker Judge call
			stage2Called++
			logger.Info("Stage 1 overlap match detected - invoking Arc Linker Judge",
				"dossier_cluster_id", d.clusterID,
				"candidate_headline", d.canonicalHeadline,
				"parent_cluster_id", h.clusterID,
				"parent_headline", h.canonicalHeadline,
				"overlap", overlap,
			)

			evalCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			decision, err := linker.JudgeContinuation(evalCtx, h.canonicalHeadline, d.canonicalHeadline)
			cancel()

			if err != nil {
				logger.Warn("Arc Linker Judge invocation failed", "error", err)
				continue
			}

			if decision != nil && decision.IsContinuation {
				logger.Info("🔗 Confirmed narrative sequel! Linking dossier to parent",
					"cluster_id", d.clusterID,
					"parent_cluster_id", h.clusterID,
					"parent_headline", h.canonicalHeadline,
					"origin_date", h.firstSeenAt,
					"confidence", decision.Confidence,
					"reason", decision.Reason,
				)

				// Update staged_dossiers
				_, updateErr := pool.Exec(ctx, `
					UPDATE staged_dossiers
					SET is_linked = TRUE,
						parent_cluster_id = $1,
						parent_canonical_headline = $2,
						external_origin_date = $3,
						updated_at = NOW()
					WHERE id = $4;
				`, h.clusterID, h.canonicalHeadline, h.firstSeenAt, d.id)

				if updateErr != nil {
					logger.Error("Failed to update staged_dossiers for linked cluster", "cluster_id", d.clusterID, "error", updateErr)
				} else {
					totalLinked++
				}

				// Also link in story_lifecycle_tracking
				_, _ = pool.Exec(ctx, `
					UPDATE story_lifecycle_tracking
					SET linked_cluster_ids = array_append(linked_cluster_ids, $1)
					WHERE cluster_id = $2 AND NOT ($1 = ANY(linked_cluster_ids));
				`, h.clusterID, d.clusterID)

				// Also register the child on the parent's lifecycle
				_, _ = pool.Exec(ctx, `
					UPDATE story_lifecycle_tracking
					SET linked_cluster_ids = array_append(linked_cluster_ids, $1)
					WHERE cluster_id = $2 AND NOT ($1 = ANY(linked_cluster_ids));
				`, d.clusterID, h.clusterID)

				break // Found parent for this dossier, proceed to next
			}
		}
	}

	fmt.Printf("\n====================================================\n")
	fmt.Printf("  Retroactive Linking Migration Completed!\n")
	fmt.Printf("  Total Unlinked Dossiers Evaluated: %d\n", len(dossiers))
	fmt.Printf("  Stage 1 Entity Pairs Checked:     %d\n", stage1Evaluated)
	fmt.Printf("  Stage 2 LLM Invocations:          %d\n", stage2Called)
	fmt.Printf("  Confirmed & Linked Clusters:      %d\n", totalLinked)
	fmt.Printf("====================================================\n\n")
}
