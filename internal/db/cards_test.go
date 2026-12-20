package db_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"manger-ampere/internal/db"
)

func TestIntelligenceCardMemoryStoreLifecycle(t *testing.T) {
	ctx := context.Background()
	store := db.NewMemoryStore()

	clusterID := "cluster-signal-101"
	storyID := "story-signal-101"

	// 1. Stage a dossier and initialize lifecycle
	now := time.Now().UTC()
	dossier := &db.StagedDossierRecord{
		ClusterID:           clusterID,
		CanonicalHeadline:   "OpenAI Unveils Autonomous Code Generation Agent",
		Vertical:            "tech",
		DetectedArchetype:   "TECHNICAL_DEBATE",
		HeatScore:           92.5,
		AudienceInterestPct: 88.0,
		Status:              "READY_TO_SYNTHESIZE",
		CreatedAt:           now,
		UpdatedAt:           now,
	}
	if err := store.SaveStagedDossier(ctx, dossier); err != nil {
		t.Fatalf("failed to stage dossier: %v", err)
	}

	lifecycle := &db.StoryLifecycleRecord{
		ClusterID:         clusterID,
		CanonicalHeadline: dossier.CanonicalHeadline,
		Vertical:          dossier.Vertical,
		PeakHeatScore:     92.5,
		FirstSeenAt:       now,
		LastActivityAt:    now,
	}
	if err := store.UpsertStoryLifecycle(ctx, lifecycle); err != nil {
		t.Fatalf("failed to upsert lifecycle: %v", err)
	}

	// 2. Synthesize SIGNAL card (Stage 0: 0-48h acute emergence)
	cardID := "card-signal-101"
	mode1JSON, _ := json.Marshal(db.Mode1Payload{
		Headline:     "OpenAI Unveils Autonomous Code Generation Agent",
		KeyTakeaways: []string{"Fully autonomous execution", "Backlash over licensing"},
	})
	mode2JSON, _ := json.Marshal(db.Mode2Payload{
		Headline:     "OpenAI Unveils Autonomous Code Generation Agent",
		KeyTakeaways: []string{"Takeaway 1", "Takeaway 2"},
		PerspectiveTriad: db.PerspectiveTriadPayload{
			TradeAnchor:        []string{"Trade Anchor point"},
			ExpertInsider:      []string{"Expert point"},
			PublicPractitioner: []string{"Public point"},
		},
		StrategicContext: "Strategic analysis",
		DownstreamImpact: "Downstream industry implications",
	})
	frontendMetricsJSON, _ := json.Marshal(db.FrontendServingMetricsPayload{
		CulturalHeatScore:   92.5,
		AudienceInterestPct: 88,
		ConsensusDelta:      "divided_backlash",
		LifecycleHorizon:    db.HorizonSignal,
	})

	card := &db.IntelligenceCardRecord{
		CardID:                 cardID,
		StoryID:                storyID,
		ClusterID:              clusterID,
		LifecycleHorizon:       db.HorizonSignal,
		StageSequence:          0,
		CanonicalHeadline:      dossier.CanonicalHeadline,
		PolishedHeadline:       "OpenAI Launches Autonomous Agent Triggering Developer Debate",
		Vertical:               "tech",
		Archetype:              "TECHNICAL_DEBATE",
		Category:               "AI Systems",
		CulturalHeatScore:      92.5,
		AudienceInterestPct:    88,
		ConsensusDelta:         "divided_backlash",
		Mode1QuickRead:         mode1JSON,
		Mode2DeepDossier:       mode2JSON,
		FrontendServingMetrics: frontendMetricsJSON,
		Status:                 "SYNTHESIZED",
		SynthesizedAt:          now,
	}

	if err := store.SaveIntelligenceCard(ctx, card); err != nil {
		t.Fatalf("failed to save card: %v", err)
	}

	// 3. Verify card fetch
	fetched, err := store.GetIntelligenceCard(ctx, cardID)
	if err != nil {
		t.Fatalf("failed to get card: %v", err)
	}
	if fetched.PolishedHeadline != card.PolishedHeadline {
		t.Errorf("expected polished headline %q, got %q", card.PolishedHeadline, fetched.PolishedHeadline)
	}
	if fetched.LifecycleHorizon != db.HorizonSignal {
		t.Errorf("expected horizon %q, got %q", db.HorizonSignal, fetched.LifecycleHorizon)
	}

	// 4. Verify staged dossier transitioned
	dossiers, err := store.GetStagedDossiers(ctx, "tech", "SYNTHESIZED", 10)
	if err != nil {
		t.Fatalf("failed to get dossiers: %v", err)
	}
	if len(dossiers) != 1 {
		t.Fatalf("expected 1 synthesized dossier, got %d", len(dossiers))
	}
	if dossiers[0].ActiveCardID != cardID {
		t.Errorf("expected ActiveCardID %q, got %q", cardID, dossiers[0].ActiveCardID)
	}
	if dossiers[0].LifecycleHorizon != db.HorizonSignal {
		t.Errorf("expected LifecycleHorizon %q, got %q", db.HorizonSignal, dossiers[0].LifecycleHorizon)
	}

	// 5. Verify story lifecycle updated with trace-back pointers
	histLifecycles, err := store.GetHistoricalLifecycles(ctx, 30)
	if err != nil {
		t.Fatalf("failed to get historical lifecycles: %v", err)
	}
	var tracked *db.StoryLifecycleRecord
	for _, l := range histLifecycles {
		if l.ClusterID == clusterID {
			tracked = l
			break
		}
	}
	if tracked == nil {
		t.Fatalf("lifecycle for cluster %s not found", clusterID)
	}
	if !tracked.HasBreakingCard {
		t.Errorf("expected HasBreakingCard to be true")
	}
	if tracked.BreakingCardID != cardID {
		t.Errorf("expected BreakingCardID %q, got %q", cardID, tracked.BreakingCardID)
	}
	if tracked.StoryID != storyID {
		t.Errorf("expected StoryID %q, got %q", storyID, tracked.StoryID)
	}

	// 6. Test unpublished cards queue
	unpub, err := store.GetUnpublishedCards(ctx, 10)
	if err != nil {
		t.Fatalf("failed to get unpublished cards: %v", err)
	}
	if len(unpub) != 1 || unpub[0].CardID != cardID {
		t.Fatalf("expected 1 unpublished card with ID %s, got %v", cardID, unpub)
	}

	// 7. Mark published
	runID := "run-" + uuid.New().String()
	if err := store.MarkCardsPublished(ctx, []string{cardID}, runID); err != nil {
		t.Fatalf("failed to mark cards published: %v", err)
	}

	unpubAfter, err := store.GetUnpublishedCards(ctx, 10)
	if err != nil {
		t.Fatalf("failed to get unpublished cards after publish: %v", err)
	}
	if len(unpubAfter) != 0 {
		t.Errorf("expected 0 unpublished cards, got %d", len(unpubAfter))
	}

	pubCard, err := store.GetIntelligenceCard(ctx, cardID)
	if err != nil {
		t.Fatalf("failed to get published card: %v", err)
	}
	if pubCard.Status != "PUBLISHED" || pubCard.RunID != runID || pubCard.PublishedAt == nil {
		t.Errorf("published card fields not properly updated: %+v", pubCard)
	}

	// 8. Test Retrospective Progression (Week 1 / RIPPLE)
	// Simulate 8 days old narrative
	eightDaysAgo := time.Now().UTC().Add(-8 * 24 * time.Hour)
	tracked.FirstSeenAt = eightDaysAgo
	tracked.WeeklySynthesisEligible = true
	_ = store.UpsertStoryLifecycle(ctx, tracked)

	eligibleWeek1, err := store.GetEligibleRetrospectiveLifecycles(ctx, db.HorizonRipple)
	if err != nil {
		t.Fatalf("failed to get eligible week1 lifecycles: %v", err)
	}
	if len(eligibleWeek1) != 1 {
		t.Fatalf("expected 1 eligible week1 lifecycle, got %d", len(eligibleWeek1))
	}

	// Synthesize Week 1 / RIPPLE Card
	week1CardID := "card-ripple-101"
	week1Card := &db.IntelligenceCardRecord{
		CardID:                 week1CardID,
		StoryID:                storyID,
		ClusterID:              clusterID,
		LifecycleHorizon:       db.HorizonRipple,
		StageSequence:          1,
		CanonicalHeadline:      dossier.CanonicalHeadline,
		PolishedHeadline:       "One Week Later: Enterprise Adoption Surges Amid Ongoing Debate",
		Vertical:               "tech",
		Archetype:              "TECHNICAL_DEBATE",
		Category:               "AI Systems",
		CulturalHeatScore:      75.0,
		AudienceInterestPct:    70,
		ConsensusDelta:         "emerging_consensus",
		Mode1QuickRead:         mode1JSON,
		Mode2DeepDossier:       mode2JSON,
		FrontendServingMetrics: frontendMetricsJSON,
		Status:                 "SYNTHESIZED",
		SynthesizedAt:          time.Now().UTC(),
	}
	if err := store.SaveIntelligenceCard(ctx, week1Card); err != nil {
		t.Fatalf("failed to save ripple card: %v", err)
	}

	// Now ripple should no longer be eligible
	eligibleWeek1After, err := store.GetEligibleRetrospectiveLifecycles(ctx, db.HorizonRipple)
	if err != nil {
		t.Fatalf("failed to check ripple eligibility: %v", err)
	}
	if len(eligibleWeek1After) != 0 {
		t.Errorf("expected 0 eligible ripple lifecycles after synthesis, got %d", len(eligibleWeek1After))
	}

	// Check narrative progression trace-back across story
	storyCards, err := store.GetCardsByStoryID(ctx, storyID)
	if err != nil {
		t.Fatalf("failed to get cards by storyID: %v", err)
	}
	if len(storyCards) != 2 {
		t.Fatalf("expected 2 story cards (signal + ripple), got %d", len(storyCards))
	}
	if storyCards[0].LifecycleHorizon != db.HorizonSignal || storyCards[1].LifecycleHorizon != db.HorizonRipple {
		t.Errorf("unexpected stage ordering: %s, %s", storyCards[0].LifecycleHorizon, storyCards[1].LifecycleHorizon)
	}
}

func TestCardExpirationAndPendingSynthesis(t *testing.T) {
	ctx := context.Background()
	store := db.NewMemoryStore()

	// 1. Setup dossiers for GetDossiersPendingSynthesis
	d1 := &db.StagedDossierRecord{
		ClusterID:         "cluster-ready-1",
		CanonicalHeadline: "Story Ready With Compression",
		Status:            "READY_TO_SYNTHESIZE",
		CompressedContext: []byte(`[{"aspect":"benchmark"}]`),
		HeatScore:         88.0,
	}
	d2 := &db.StagedDossierRecord{
		ClusterID:         "cluster-needs-resynth",
		CanonicalHeadline: "Story Synthesized But Material Delta Occurred",
		Status:            "SYNTHESIZED",
		NeedsReSynthesis:  true,
		CompressedContext: []byte(`[{"aspect":"update"}]`),
		HeatScore:         91.0,
	}
	d3 := &db.StagedDossierRecord{
		ClusterID:         "cluster-stable",
		CanonicalHeadline: "Story Stable Done",
		Status:            "SYNTHESIZED",
		NeedsReSynthesis:  false,
		CompressedContext: []byte(`[{"aspect":"done"}]`),
		HeatScore:         85.0,
	}
	_ = store.SaveStagedDossier(ctx, d1)
	_ = store.SaveStagedDossier(ctx, d2)
	_ = store.SaveStagedDossier(ctx, d3)

	pending, err := store.GetDossiersPendingSynthesis(ctx, 10)
	if err != nil {
		t.Fatalf("failed to get pending synthesis dossiers: %v", err)
	}
	if len(pending) != 2 {
		t.Fatalf("expected 2 pending dossiers, got %d", len(pending))
	}
	if pending[0].ClusterID != "cluster-needs-resynth" || pending[1].ClusterID != "cluster-ready-1" {
		t.Errorf("unexpected pending order: %s, %s", pending[0].ClusterID, pending[1].ClusterID)
	}

	// 2. Setup cards for ExpireStaleUnpublishedCards
	now := time.Now().UTC()
	staleCard := &db.IntelligenceCardRecord{
		CardID:           "card-stale-25h",
		ClusterID:        "cluster-ready-1",
		LifecycleHorizon: "breaking",
		Status:           "SYNTHESIZED",
		SynthesizedAt:    now.Add(-25 * time.Hour),
	}
	freshCard := &db.IntelligenceCardRecord{
		CardID:           "card-fresh-2h",
		ClusterID:        "cluster-needs-resynth",
		LifecycleHorizon: "breaking",
		Status:           "SYNTHESIZED",
		SynthesizedAt:    now.Add(-2 * time.Hour),
	}
	_ = store.SaveIntelligenceCard(ctx, staleCard)
	_ = store.SaveIntelligenceCard(ctx, freshCard)

	// Expire cards older than 24 hours
	expiredCount, err := store.ExpireStaleUnpublishedCards(ctx, 24*time.Hour)
	if err != nil {
		t.Fatalf("failed to expire stale cards: %v", err)
	}
	if expiredCount != 1 {
		t.Errorf("expected 1 expired card, got %d", expiredCount)
	}

	fetchedStale, _ := store.GetIntelligenceCard(ctx, "card-stale-25h")
	if fetchedStale.Status != "EXPIRED_STALE" {
		t.Errorf("expected card-stale-25h to be EXPIRED_STALE, got %s", fetchedStale.Status)
	}
	fetchedFresh, _ := store.GetIntelligenceCard(ctx, "card-fresh-2h")
	if fetchedFresh.Status != "SYNTHESIZED" {
		t.Errorf("expected card-fresh-2h to remain SYNTHESIZED, got %s", fetchedFresh.Status)
	}
}
