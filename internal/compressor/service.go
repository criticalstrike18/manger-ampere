package compressor

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"manger-ampere/internal/db"
	"manger-ampere/internal/monitor"
	"manger-ampere/internal/reranker"
)

// Service coordinates background comment hydration and context compression for ready clusters
type Service struct {
	store    db.Store
	client   *Client
	reranker reranker.Reranker
	cfg      Config
	mon     *monitor.Client
	logger  *slog.Logger
	stopCh  chan struct{}
	running bool
	mu      sync.Mutex
}

// NewService creates a candidate compression orchestrator
func NewService(store db.Store, client *Client, cfg Config, mon *monitor.Client, logger *slog.Logger) *Service {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.CandidatePoolLimit <= 0 {
		cfg.CandidatePoolLimit = 150
	}
	if cfg.BGEURL == "" {
		cfg.BGEURL = "http://localhost:8088"
	}

	bgeClient := reranker.NewClient(reranker.Config{
		ServiceURL: cfg.BGEURL,
		Enabled:    cfg.EnableBGERerank,
	}, logger)

	return &Service{
		store:    store,
		client:   client,
		reranker: bgeClient,
		cfg:      cfg,
		mon:      mon,
		logger:   logger,
		stopCh:   make(chan struct{}),
	}
}

// SetReranker allows injecting a custom or mock reranker for testing
func (s *Service) SetReranker(r reranker.Reranker) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reranker = r
}

// Start spawns the background compression ticker
func (s *Service) Start(ctx context.Context) {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return
	}
	s.running = true
	s.mu.Unlock()

	s.logger.Info("Starting Candidate Context Compression worker",
		"interval_sec", s.cfg.IntervalSec,
		"model", s.cfg.Model,
		"fallback_model", s.cfg.FallbackModel,
		"min_comments", s.cfg.MinCommentsToCompress,
		"batch_size", s.cfg.BatchSize,
	)

	go s.loop(ctx)
}

// Stop gracefully terminates the compression worker
func (s *Service) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.running {
		return
	}
	s.running = false
	close(s.stopCh)
}

func (s *Service) loop(ctx context.Context) {
	ticker := time.NewTicker(time.Duration(s.cfg.IntervalSec) * time.Second)
	defer ticker.Stop()

	// Initial run shortly after startup
	select {
	case <-time.After(5 * time.Second):
		_ = s.RunCycle(ctx)
	case <-s.stopCh:
		return
	case <-ctx.Done():
		return
	}

	for {
		select {
		case <-ticker.C:
			_ = s.RunCycle(ctx)
		case <-s.stopCh:
			return
		case <-ctx.Done():
			return
		}
	}
}

// RunCycle processes pending READY_TO_SYNTHESIZE clusters needing context compression
func (s *Service) RunCycle(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 1. Fetch dossiers ready for synthesis that have not yet been compressed
	pending, err := s.store.GetDossiersPendingCompression(ctx, s.cfg.BatchSize)
	if err != nil {
		return fmt.Errorf("failed to fetch dossiers pending compression: %w", err)
	}

	if len(pending) == 0 {
		return nil
	}

	s.logger.Info("Starting context compression cycle", "pending_dossiers", len(pending))

	for _, dossier := range pending {
		start := time.Now()

		// 2. Fetch raw comments for member articles (fetching wider candidate pool for BGE reranker)
		poolLimit := s.cfg.CandidatePoolLimit
		if poolLimit <= 0 {
			poolLimit = 150
		}
		comments, err := s.store.GetCommentsForArticles(ctx, dossier.MemberArticleIDs, poolLimit)
		if err != nil {
			s.logger.Warn("Failed to fetch comments for cluster articles, checking hydrated fallback",
				"cluster_id", dossier.ClusterID, "error", err)
		}

		// Fallback: If no comments in comments table, inspect hydrated_comments JSONB
		if len(comments) == 0 && len(dossier.HydratedComments) > 0 {
			var fallbackComments []string
			if err := json.Unmarshal(dossier.HydratedComments, &fallbackComments); err == nil {
				for i, txt := range fallbackComments {
					comments = append(comments, &db.CommentRecord{
						ID:     fmt.Sprintf("%s_c%d", dossier.ClusterID, i),
						Author: "community",
						Body:   txt,
						Score:  10,
					})
				}
			}
		}

		// 2b. Semantic Comment Reranking (BGE Cross-Encoder):
		// Surface buried substantive engineering/expert debate points over early low-effort memes
		if len(comments) > s.cfg.MaxInputComments && s.reranker != nil {
			reranked, rErr := s.reranker.RerankComments(ctx, dossier.CanonicalHeadline, comments, s.cfg.MaxInputComments)
			if rErr == nil && len(reranked) > 0 {
				comments = reranked
			}
		}

		var debatePoints []DebatePoint

		// 3. Routing: direct pass-through for low-volume vs LLM compression for high-volume
		if len(comments) <= s.cfg.MinCommentsToCompress {
			// Direct pass-through formatting without burning LLM tokens
			for _, c := range comments {
				body := strings.TrimSpace(c.Body)
				if body == "" {
					continue
				}
				quote := body
				if len(quote) > 160 {
					quote = quote[:160] + "..."
				}
				debatePoints = append(debatePoints, DebatePoint{
					Aspect:         truncateWords(body, 5),
					Sentiment:      SentimentPushback,
					Detail:         truncateWords(body, 20),
					VerbatimQuote:  quote,
					Author:         c.Author,
					RelevanceScore: 0.80,
				})
			}
		} else {
			// High-volume comments (> MinCommentsToCompress): invoke LLM compression
			if s.client != nil {
				compCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
				points, err := s.client.CompressComments(compCtx, dossier.CanonicalHeadline, dossier.Vertical, dossier.DetectedArchetype, comments)
				cancel()
				if err != nil {
					s.logger.Error("LLM compression failed for cluster",
						"cluster_id", dossier.ClusterID,
						"comments_count", len(comments),
						"error", err,
					)
					// Fallback to top 15 comments pass-through
					for i, c := range comments {
						if i >= 15 {
							break
						}
						debatePoints = append(debatePoints, DebatePoint{
							Aspect:         truncateWords(c.Body, 5),
							Sentiment:      SentimentPushback,
							Detail:         truncateWords(c.Body, 20),
							VerbatimQuote:  c.Body,
							Author:         c.Author,
							RelevanceScore: 0.75,
						})
					}
				} else {
					debatePoints = points
				}
			}
		}

		duration := time.Since(start)

		// 4. Construct CompressedContext payload
		modelUsed := s.cfg.Model
		if s.client != nil {
			modelUsed = s.client.Model()
		}
		compContext := CompressedContext{
			ClusterID:               dossier.ClusterID,
			CanonicalHeadline:       dossier.CanonicalHeadline,
			Vertical:                dossier.Vertical,
			DetectedArchetype:       dossier.DetectedArchetype,
			IsLinked:                dossier.IsLinked,
			ParentClusterID:         dossier.ParentClusterID,
			ParentCanonicalHeadline: dossier.ParentCanonicalHeadline,
			ExternalOriginDate:      dossier.ExternalOriginDate,
			OriginalCommentCount:    len(comments),
			CompressedPointCount:    len(debatePoints),
			DebatePoints:            debatePoints,
			CompressionModel:        modelUsed,
			CompressedAt:            time.Now().UTC(),
			CompressionDurationMs:   duration.Milliseconds(),
		}

		contextBytes, err := json.Marshal(compContext)
		if err != nil {
			s.logger.Error("Failed to marshal compressed context", "cluster_id", dossier.ClusterID, "error", err)
			continue
		}

		// 5. Persist to staged_dossiers
		if err := s.store.SaveCompressedContext(ctx, dossier.ClusterID, contextBytes); err != nil {
			s.logger.Error("Failed to save compressed context to DB", "cluster_id", dossier.ClusterID, "error", err)
			continue
		}

		// 6. Report to monitoring
		if s.mon != nil {
			s.mon.RecordCompressionEvent(
				dossier.ClusterID,
				len(comments),
				len(debatePoints),
				duration.Milliseconds(),
			)
		}

		s.logger.Info("Compressed cluster comments successfully",
			"cluster_id", dossier.ClusterID,
			"original_comments", len(comments),
			"debate_points", len(debatePoints),
			"duration_ms", duration.Milliseconds(),
		)
	}

	return nil
}

func truncateWords(text string, maxWords int) string {
	words := strings.Fields(text)
	if len(words) <= maxWords {
		return strings.Join(words, " ")
	}
	return strings.Join(words[:maxWords], " ") + "..."
}
