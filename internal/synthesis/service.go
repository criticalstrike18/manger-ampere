package synthesis

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"manger-ampere/internal/compressor"
	"manger-ampere/internal/db"
	"manger-ampere/internal/monitor"
)

// Service orchestrates the autonomous intelligence card synthesis pipeline
type Service struct {
	store  db.Store
	synth  Synthesizer
	cfg    Config
	mon    *monitor.Client
	logger *slog.Logger
}

// NewService initializes the card synthesis daemon
func NewService(store db.Store, synth Synthesizer, cfg Config, mon *monitor.Client, logger *slog.Logger) *Service {
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		store:  store,
		synth:  synth,
		cfg:    cfg,
		mon:    mon,
		logger: logger,
	}
}

// Start launches the background synthesis loop
func (s *Service) Start(ctx context.Context) {
	ticker := time.NewTicker(time.Duration(s.cfg.IntervalSec) * time.Second)
	s.logger.Info("Starting Autonomous Intelligence Card Synthesis Daemon",
		"interval_sec", s.cfg.IntervalSec,
		"batch_size", s.cfg.BatchSize,
		"model", s.cfg.SynthesisModel,
	)

	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				s.logger.Info("Card synthesis daemon shutting down")
				return
			case <-ticker.C:
				if err := s.RunCycle(ctx); err != nil {
					s.logger.Error("Error during card synthesis cycle", "error", err)
				}
			}
		}
	}()
}

// RunCycle executes one end-to-end synthesis round across mature dossiers
func (s *Service) RunCycle(ctx context.Context) error {
	// 1. Enforce 24-Hour Strict Velocity Shelf-Life on stale unpublished cards
	expiredCount, err := s.store.ExpireStaleUnpublishedCards(ctx, time.Duration(s.cfg.CardExpirationHours)*time.Hour)
	if err != nil {
		s.logger.Warn("Failed to expire stale unpublished cards", "error", err)
	} else if expiredCount > 0 {
		s.logger.Info("Purged stale unpublished breaking cards beyond 24h velocity shelf-life", "expired_count", expiredCount)
	}

	// 2. Fetch mature clusters ready for synthesis (READY_TO_SYNTHESIZE + compressed_context OR needs_re_synthesis)
	dossiers, err := s.store.GetDossiersPendingSynthesis(ctx, s.cfg.BatchSize)
	if err != nil {
		if s.mon != nil {
			s.mon.Log(monitor.LogLevelError, fmt.Sprintf("❌ [SYNTHESIS-CYCLE] Failed to fetch eligible dossiers: %v", err))
		}
		return fmt.Errorf("fetch dossiers pending synthesis: %w", err)
	}

	if len(dossiers) == 0 {
		if s.mon != nil {
			s.mon.UpdateSynthesisState("IDLE", "", "", "")
		}
		return nil
	}

	s.logger.Info("Synthesizing qualified dossiers into Dual-Mode Cards", "count", len(dossiers))
	if s.mon != nil {
		s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("⚡ [SYNTHESIS-CYCLE] Starting batch of %d mature dossiers ready for synthesis", len(dossiers)))
	}

	for _, d := range dossiers {
		if err := s.synthesizeDossier(ctx, d); err != nil {
			s.logger.Error("Failed to synthesize dossier", "cluster_id", d.ClusterID, "error", err)
		}
	}

	if s.mon != nil {
		s.mon.UpdateSynthesisState("IDLE", "", "", "")
	}

	return nil
}

func (s *Service) synthesizeDossier(ctx context.Context, d *db.StagedDossierRecord) error {
	// 1. Unmarshal partition members (Trade Anchors and Expert Insiders)
	var partition MemberPartitionPayload
	if len(d.MemberRecords) > 0 {
		_ = json.Unmarshal(d.MemberRecords, &partition)
	}

	// 2. Unmarshal structured debate points from compressor
	var debatePoints []compressor.DebatePoint
	if len(d.CompressedContext) > 0 {
		_ = json.Unmarshal(d.CompressedContext, &debatePoints)
	}

	// Fallback trade anchors from headline if empty
	if len(partition.TradeAnchors) == 0 {
		partition.TradeAnchors = []MemberArticleSummary{
			{
				Title:      d.CanonicalHeadline,
				SourceCode: d.Vertical,
				Content:    d.CanonicalHeadline,
			},
		}
	}

	s.logger.Info("⚡ Executing 3-Pillar Triad Synthesis Harness",
		"cluster_id", d.ClusterID,
		"headline", d.CanonicalHeadline,
		"trade_anchors", len(partition.TradeAnchors),
		"expert_insiders", len(partition.ExpertInsiders),
		"debate_points", len(debatePoints),
	)

	// Step 3: Trade Anchors & Operational Facts
	if s.mon != nil {
		s.mon.UpdateSynthesisState("STEP_3_TRADE_ANCHORS", d.ClusterID, d.CanonicalHeadline, d.Vertical)
		s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("⚓ [STEP-3-START] Trade anchor fact extraction for %s [%s]", d.CanonicalHeadline, d.Vertical))
	}
	step3Start := time.Now()
	tradeResult, err := s.synth.SynthesizeTradeAnchors(ctx, d.CanonicalHeadline, d.Vertical, partition.TradeAnchors)
	step3Dur := time.Since(step3Start).Milliseconds()
	if err != nil {
		if s.mon != nil {
			s.mon.RecordSynthesisFailure(d.ClusterID, d.CanonicalHeadline, d.Vertical, "STEP_3_TRADE_ANCHORS", err)
			s.mon.Log(monitor.LogLevelError, fmt.Sprintf("❌ [STEP-3-FAILED] %s: %v", d.CanonicalHeadline, err))
		}
		return fmt.Errorf("step 3 trade anchors: %w", err)
	}
	if s.mon != nil {
		s.mon.RecordSynthesisStep(d.ClusterID, d.CanonicalHeadline, d.Vertical, "STEP_3_TRADE_ANCHORS", "SUCCESS", step3Dur, "")
		s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("⚓ [STEP-3-DONE] Extracted %d trade anchor points in %dms for: %s", len(tradeResult.TradeAnchorPoints), step3Dur, d.CanonicalHeadline))
	}

	// Step 4: Cultural Expert & Strategic Insider Analysis
	if s.mon != nil {
		s.mon.UpdateSynthesisState("STEP_4_EXPERT_INSIDER", d.ClusterID, d.CanonicalHeadline, d.Vertical)
		s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("🧠 [STEP-4-START] Cultural expert deduction for %s", d.CanonicalHeadline))
	}
	step4Start := time.Now()
	expertResult, err := s.synth.SynthesizeExpertInsider(ctx, d.CanonicalHeadline, d.Vertical, tradeResult.TradeAnchorPoints, partition.ExpertInsiders)
	step4Dur := time.Since(step4Start).Milliseconds()
	if err != nil {
		if s.mon != nil {
			s.mon.RecordSynthesisFailure(d.ClusterID, d.CanonicalHeadline, d.Vertical, "STEP_4_EXPERT_INSIDER", err)
			s.mon.Log(monitor.LogLevelError, fmt.Sprintf("❌ [STEP-4-FAILED] %s: %v", d.CanonicalHeadline, err))
		}
		return fmt.Errorf("step 4 expert insider: %w", err)
	}
	if s.mon != nil {
		s.mon.RecordSynthesisStep(d.ClusterID, d.CanonicalHeadline, d.Vertical, "STEP_4_EXPERT_INSIDER", "SUCCESS", step4Dur, "")
		s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("🧠 [STEP-4-DONE] Extracted %d expert deductions in %dms for: %s", len(expertResult.ExpertInsiderPoints), step4Dur, d.CanonicalHeadline))
	}

	// Step 5: Master Editorial Synthesis & Assembly
	if s.mon != nil {
		s.mon.UpdateSynthesisState("STEP_5_MASTER_EDITORIAL", d.ClusterID, d.CanonicalHeadline, d.Vertical)
		s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("✍️ [STEP-5-START] Master editorial card assembly for %s", d.CanonicalHeadline))
	}
	step5Start := time.Now()
	masterOut, err := s.synth.SynthesizeMasterCard(ctx, d.CanonicalHeadline, d.Vertical, d.DetectedArchetype,
		d.HeatScore, d.AudienceInterestPct, debatePoints, tradeResult.TradeAnchorPoints, expertResult.ExpertInsiderPoints)
	step5Dur := time.Since(step5Start).Milliseconds()
	if err != nil {
		if s.mon != nil {
			s.mon.RecordSynthesisFailure(d.ClusterID, d.CanonicalHeadline, d.Vertical, "STEP_5_MASTER_EDITORIAL", err)
			s.mon.Log(monitor.LogLevelError, fmt.Sprintf("❌ [STEP-5-FAILED] %s: %v", d.CanonicalHeadline, err))
		}
		return fmt.Errorf("step 5 master editorial: %w", err)
	}
	if s.mon != nil {
		s.mon.RecordSynthesisStep(d.ClusterID, d.CanonicalHeadline, d.Vertical, "STEP_5_MASTER_EDITORIAL", "SUCCESS", step5Dur, "")
		s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("✍️ [STEP-5-DONE] Master card assembled in %dms: %s", step5Dur, masterOut.Mode1QuickRead.Headline))
	}

	// 3. Serialize payloads
	mode1JSON, err := json.Marshal(masterOut.Mode1QuickRead)
	if err != nil {
		return fmt.Errorf("marshal mode 1: %w", err)
	}

	mode2JSON, err := json.Marshal(masterOut.Mode2Deep)
	if err != nil {
		return fmt.Errorf("marshal mode 2: %w", err)
	}

	consensusDelta := masterOut.ConsensusDelta
	if consensusDelta == "" {
		consensusDelta = "divided_backlash"
	}

	frontendMetricsJSON, err := json.Marshal(db.FrontendServingMetricsPayload{
		CulturalHeatScore:   d.HeatScore,
		AudienceInterestPct: int(d.AudienceInterestPct),
		ConsensusDelta:      consensusDelta,
		LifecycleHorizon:    d.LifecycleHorizon,
	})
	if err != nil {
		return fmt.Errorf("marshal frontend metrics: %w", err)
	}

	horizon := d.LifecycleHorizon
	if horizon == "" {
		horizon = "breaking"
	}

	storyID := d.ParentClusterID
	if storyID == "" {
		storyID = fmt.Sprintf("story_%s", d.ClusterID)
	}

	cardID := fmt.Sprintf("card_%s_%s", horizon, d.ClusterID)

	// Extract lead info from first trade anchor if available
	var leadAuthor, leadURL string
	if len(partition.TradeAnchors) > 0 {
		leadAuthor = partition.TradeAnchors[0].Author
		leadURL = partition.TradeAnchors[0].URL
	}

	card := &db.IntelligenceCardRecord{
		CardID:                 cardID,
		StoryID:                storyID,
		ClusterID:              d.ClusterID,
		LifecycleHorizon:       horizon,
		StageSequence:          d.StageSequence,
		IsFinalOutcome:         false,
		CanonicalHeadline:      d.CanonicalHeadline,
		PolishedHeadline:       masterOut.Mode1QuickRead.Headline,
		Vertical:               d.Vertical,
		Archetype:              d.DetectedArchetype,
		Category:               resolveCategory(d.Vertical),
		LeadAuthor:             leadAuthor,
		LeadURL:                leadURL,
		TotalClusterItems:      d.ArticleCount,
		TotalClusterComments:   d.CommentCount,
		Rank:                   1,
		CulturalHeatScore:      d.HeatScore,
		AudienceInterestPct:    int(d.AudienceInterestPct),
		ConsensusDelta:         consensusDelta,
		Mode1QuickRead:         mode1JSON,
		Mode2DeepDossier:       mode2JSON,
		FrontendServingMetrics: frontendMetricsJSON,
		Status:                 "SYNTHESIZED",
		SynthesizedAt:          time.Now().UTC(),
	}

	if s.mon != nil {
		s.mon.UpdateSynthesisState("SAVING_CARD", d.ClusterID, card.PolishedHeadline, d.Vertical)
	}

	if err := s.store.SaveIntelligenceCard(ctx, card); err != nil {
		if s.mon != nil {
			s.mon.RecordSynthesisFailure(d.ClusterID, d.CanonicalHeadline, d.Vertical, "SAVING_CARD", err)
			s.mon.Log(monitor.LogLevelError, fmt.Sprintf("❌ [CARD-SAVE-FAILED] %s: %v", cardID, err))
		}
		return fmt.Errorf("save intelligence card: %w", err)
	}

	s.logger.Info("✅ Successfully synthesized Dual-Mode Card",
		"card_id", cardID,
		"headline", card.PolishedHeadline,
		"horizon", horizon,
		"stage_sequence", d.StageSequence,
		"heat", card.CulturalHeatScore,
	)

	if s.mon != nil {
		s.mon.RecordCardSynthesized(cardID, d.ClusterID, d.Vertical, card.PolishedHeadline, horizon)
		s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("🎉 [CARD-SAVED] Stored Dual-Mode Card %s in PostgreSQL (%s, heat=%.1f): %s", cardID, d.Vertical, card.CulturalHeatScore, card.PolishedHeadline))
	}

	return nil
}

func resolveCategory(vertical string) string {
	switch strings.ToLower(vertical) {
	case "content_ai", "ai":
		return "Artificial Intelligence"
	case "content_software", "software":
		return "Software Engineering"
	case "content_startup", "startups", "startup":
		return "Startups & Venture"
	case "content_entertainment", "entertainment":
		return "Entertainment & Media"
	default:
		return "Technology & Markets"
	}
}
