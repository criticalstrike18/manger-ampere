package clustering

import (
	"context"
	"math"
	"testing"
	"time"

	"manger-ampere/internal/db"
)

func TestCosineSimilarity(t *testing.T) {
	vecA := []float32{1.0, 0.0, 0.0}
	vecB := []float32{1.0, 0.0, 0.0}
	vecC := []float32{0.0, 1.0, 0.0}
	vecD := []float32{-1.0, 0.0, 0.0}

	simIdentical := CosineSimilarity(vecA, vecB)
	if math.Abs(simIdentical-1.0) > 1e-5 {
		t.Fatalf("Expected identical cosine similarity 1.0, got %f", simIdentical)
	}

	simOrtho := CosineSimilarity(vecA, vecC)
	if math.Abs(simOrtho-0.0) > 1e-5 {
		t.Fatalf("Expected orthogonal cosine similarity 0.0, got %f", simOrtho)
	}

	simOpposite := CosineSimilarity(vecA, vecD)
	if math.Abs(simOpposite-(-1.0)) > 1e-5 {
		t.Fatalf("Expected opposite cosine similarity -1.0, got %f", simOpposite)
	}
}

func TestExtractNamedEntitiesAndOverlap(t *testing.T) {
	textA := "OpenAI releases Sora video model with major NVIDIA GPU infrastructure"
	textB := "Developers test OpenAI Sora output on NVIDIA H100 clusters"
	textC := "Google announces Gemini update with DeepMind robotics breakthrough"

	entA := ExtractNamedEntities(textA)
	entB := ExtractNamedEntities(textB)
	entC := ExtractNamedEntities(textC)

	overlapAB := EntityOverlapCount(entA, entB)
	if overlapAB < 2 {
		t.Fatalf("Expected at least 2 overlapping entities (openai, sora, nvidia) between A and B, got %d", overlapAB)
	}

	overlapAC := EntityOverlapCount(entA, entC)
	if overlapAC > 1 {
		t.Fatalf("Expected minimal overlap between A and C, got %d", overlapAC)
	}
}

// TestStrictNonTransitiveBinding verifies that candidate items only join if they match
// the ANCHOR SEED directly, preventing chained newsletter merges
func TestStrictNonTransitiveBinding(t *testing.T) {
	cfg := DefaultConfig()
	engine := NewEngine(cfg)

	// Seed Anchor S: [1.0, 0.0, 0.0]
	seed := &db.ClusterableArticleRecord{
		ID:                  "seed_1",
		Title:               "Anthropic Announces Claude 3.7 Sonnet Hybrid Architecture",
		Vertical:            "content_ai",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.80,
		AudienceInterestPct: 90.0,
		Embedding:           []float32{1.0, 0.0, 0.0},
		ExtractedAt:         time.Now().UTC().Add(-14 * time.Hour),
	}

	// Article A: Close to Seed S (dot = 0.90)
	artA := &db.ClusterableArticleRecord{
		ID:                  "art_a",
		Title:               "Benchmark tests confirm Claude 3.7 reasoning speed parity",
		Vertical:            "content_ai",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.60,
		AudienceInterestPct: 75.0,
		Embedding:           []float32{0.90, 0.435, 0.0}, // Cosine to S = 0.90
		ExtractedAt:         time.Now().UTC().Add(-13 * time.Hour),
	}

	// Article B: Close to Article A, but FAR from Seed S (Cosine to S = 0.50)
	artB := &db.ClusterableArticleRecord{
		ID:                  "art_b",
		Title:               "Cloudflare worker deployment optimizations and edge routing",
		Vertical:            "content_ai",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.50,
		AudienceInterestPct: 60.0,
		Embedding:           []float32{0.50, 0.866, 0.0}, // Cosine to S = 0.50 (< 0.77 threshold)
		ExtractedAt:         time.Now().UTC().Add(-12 * time.Hour),
	}

	articles := []*db.ClusterableArticleRecord{seed, artA, artB}
	clusters := engine.FormClusters(articles, nil, nil)

	if len(clusters) == 0 {
		t.Fatalf("Expected at least one cluster to form")
	}

	mainCluster := clusters[0]
	// Verify Seed and A are absorbed into main cluster
	hasSeed := false
	hasA := false
	hasB := false
	for _, id := range mainCluster.MemberArticleIDs {
		if id == "seed_1" {
			hasSeed = true
		}
		if id == "art_a" {
			hasA = true
		}
		if id == "art_b" {
			hasB = true
		}
	}

	if !hasSeed || !hasA {
		t.Fatalf("Main cluster should contain seed and article A")
	}

	if hasB {
		t.Fatalf("Strict non-transitive rule failed! Article B was absorbed into seed cluster despite low similarity to seed!")
	}
}

// TestJevRolePartitioning verifies that members inside the cluster are categorized into
// TradeAnchors, ExpertInsiders, and PublicReactions
func TestJevRolePartitioning(t *testing.T) {
	cfg := DefaultConfig()
	engine := NewEngine(cfg)

	now := time.Now().UTC().Add(-15 * time.Hour)

	seed := &db.ClusterableArticleRecord{
		ID:                  "seed_1",
		Title:               "DeepSeek Releases Open Weights R1 Reasoning Model",
		Vertical:            "content_ai",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.90,
		AudienceInterestPct: 95.0,
		Embedding:           []float32{0.9, 0.1, 0.0},
		ExtractedAt:         now,
	}

	insider := &db.ClusterableArticleRecord{
		ID:                  "insider_1",
		Title:               "DeepSeek R1 Architecture teardown and training cost analysis",
		Vertical:            "content_ai",
		SignalRole:          "expert_insider_analysis",
		StoryGravity:        0.75,
		AudienceInterestPct: 85.0,
		Embedding:           []float32{0.88, 0.12, 0.0},
		ExtractedAt:         now.Add(1 * time.Hour),
	}

	reaction := &db.ClusterableArticleRecord{
		ID:                  "reaction_1",
		Title:               "Reddit r/LocalLLaMA benchmarks DeepSeek R1 locally on Mac Studio",
		Vertical:            "content_ai",
		SignalRole:          "public_practitioner_reaction",
		StoryGravity:        0.55,
		AudienceInterestPct: 80.0,
		Embedding:           []float32{0.87, 0.13, 0.0},
		ExtractedAt:         now.Add(2 * time.Hour),
		TopCommentsSummary:  "u/dev1: Quantization runs surprisingly well || u/dev2: Context length drops throughput",
	}

	clusters := engine.FormClusters([]*db.ClusterableArticleRecord{seed, insider, reaction}, nil, nil)
	if len(clusters) != 1 {
		t.Fatalf("Expected 1 unified cluster, got %d", len(clusters))
	}

	cl := clusters[0]
	if len(cl.Partition.TradeAnchors) != 1 || cl.Partition.TradeAnchors[0].ArticleID != "seed_1" {
		t.Fatalf("Expected TradeAnchors to have seed_1, got %+v", cl.Partition.TradeAnchors)
	}
	if len(cl.Partition.ExpertInsiders) != 1 || cl.Partition.ExpertInsiders[0].ArticleID != "insider_1" {
		t.Fatalf("Expected ExpertInsiders to have insider_1, got %+v", cl.Partition.ExpertInsiders)
	}
	if len(cl.Partition.PublicReactions) != 1 || cl.Partition.PublicReactions[0].ArticleID != "reaction_1" {
		t.Fatalf("Expected PublicReactions to have reaction_1, got %+v", cl.Partition.PublicReactions)
	}
	if len(cl.HydratedComments) == 0 {
		t.Fatalf("Expected hydrated comments to be captured from public reactions")
	}
}

// TestIndependentAndLinkedClusters verifies that distinct chronological stories form
// independent clusters, but are bound together via story_lifecycle_tracking
func TestIndependentAndLinkedClusters(t *testing.T) {
	cfg := DefaultConfig()
	engine := NewEngine(cfg)

	// Historical cluster from 5 days ago: "OpenAI Announces GPT-5 Developer Beta"
	historical := []*db.StoryLifecycleRecord{
		{
			ClusterID:         "cluster_20260920_gpt5ann",
			CanonicalHeadline: "OpenAI Announces GPT-5 Developer Beta Access",
			Vertical:          "content_ai",
			InitialGravity:    0.85,
			FirstSeenAt:       time.Now().UTC().Add(-5 * 24 * time.Hour),
			LastActivityAt:    time.Now().UTC().Add(-4 * 24 * time.Hour),
		},
	}

	// New story today: "Publishers File Copyright Lawsuit Against OpenAI Over GPT-5 Training Data"
	todayNews := &db.ClusterableArticleRecord{
		ID:                  "lawsuit_1",
		Title:               "Publishers File Class Action Lawsuit Against OpenAI GPT-5 Over Training Data",
		Vertical:            "content_ai",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.80,
		AudienceInterestPct: 88.0,
		Embedding:           []float32{0.5, 0.5, 0.5},
		ExtractedAt:         time.Now().UTC().Add(-14 * time.Hour),
	}

	clusters := engine.FormClusters([]*db.ClusterableArticleRecord{todayNews}, nil, historical)
	if len(clusters) != 1 {
		t.Fatalf("Expected 1 cluster, got %d", len(clusters))
	}

	cl := clusters[0]
	// Must have a new cluster ID (independent cluster)
	if cl.ClusterID == "cluster_20260920_gpt5ann" {
		t.Fatalf("Daily cluster should have a unique ID, not overwrite historical ID!")
	}

	// Must be flagged as linked to parent historical arc
	if !cl.IsLinked {
		t.Fatalf("Expected cluster to be flagged as IsLinked = true")
	}
	if cl.ParentClusterID != "cluster_20260920_gpt5ann" {
		t.Fatalf("Expected ParentClusterID 'cluster_20260920_gpt5ann', got %s", cl.ParentClusterID)
	}
	if cl.ParentCanonicalHeadline != "OpenAI Announces GPT-5 Developer Beta Access" {
		t.Fatalf("Expected ParentCanonicalHeadline 'OpenAI Announces GPT-5 Developer Beta Access', got %s", cl.ParentCanonicalHeadline)
	}
	if cl.ExternalOriginDate == nil || cl.ExternalOriginDate.IsZero() {
		t.Fatalf("Expected ExternalOriginDate to be set")
	}

	// Verify active dossier rehydration preserves all lifecycle fields across cycles
	activeDossier := &db.StagedDossierRecord{
		ClusterID:               cl.ClusterID,
		SeedArticleID:           cl.SeedArticleID,
		CanonicalHeadline:       cl.CanonicalHeadline,
		Vertical:                cl.Vertical,
		DetectedArchetype:       cl.DetectedArchetype,
		HeatScore:               cl.HeatScore,
		Status:                  cl.Status,
		IsLinked:                cl.IsLinked,
		ParentClusterID:         cl.ParentClusterID,
		ParentCanonicalHeadline: cl.ParentCanonicalHeadline,
		ExternalOriginDate:      cl.ExternalOriginDate,
		MemberArticleIDs:        cl.MemberArticleIDs,
	}

	rehydratedClusters := engine.FormClusters([]*db.ClusterableArticleRecord{todayNews}, []*db.StagedDossierRecord{activeDossier}, nil)
	if len(rehydratedClusters) != 1 {
		t.Fatalf("Expected 1 rehydrated cluster, got %d", len(rehydratedClusters))
	}
	reh := rehydratedClusters[0]
	if !reh.IsLinked {
		t.Fatalf("Expected rehydrated cluster to retain IsLinked=true")
	}
	if reh.ParentClusterID != cl.ParentClusterID {
		t.Fatalf("Expected rehydrated ParentClusterID %s, got %s", cl.ParentClusterID, reh.ParentClusterID)
	}
	if reh.ParentCanonicalHeadline != cl.ParentCanonicalHeadline {
		t.Fatalf("Expected rehydrated ParentCanonicalHeadline %s, got %s", cl.ParentCanonicalHeadline, reh.ParentCanonicalHeadline)
	}
	if reh.ExternalOriginDate == nil || *reh.ExternalOriginDate != *cl.ExternalOriginDate {
		t.Fatalf("Expected rehydrated ExternalOriginDate to match")
	}
}

// TestCulturalHeatAndMaturationGate verifies the 12-hour incubation, 80% default threshold,
// and 75% fallback valve
func TestCulturalHeatAndMaturationGate(t *testing.T) {
	cfg := DefaultConfig()
	engine := NewEngine(cfg)

	// Case 1: High heat story (> 80%), but only 4 hours old (NOT MATURED)
	youngStory := &db.ClusterableArticleRecord{
		ID:                  "young_1",
		Title:               "NVIDIA Unveils Blackwell Ultra B300 GPU Architecture",
		Vertical:            "content_ai",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.75, // Not fast-track emergency (< 0.85)
		AudienceInterestPct: 90.0,
		CommentsCount:       120,
		Embedding:           []float32{1.0, 0.0, 0.0},
		ExtractedAt:         time.Now().UTC().Add(-4 * time.Hour), // 4h old
	}

	clustersYoung := engine.FormClusters([]*db.ClusterableArticleRecord{youngStory}, nil, nil)
	if len(clustersYoung) != 1 {
		t.Fatalf("Expected 1 cluster")
	}
	if clustersYoung[0].Status != "STAGED" {
		t.Fatalf("Young cluster (4h old) should remain in STAGED status for incubation, got %s", clustersYoung[0].Status)
	}

	// Case 2: Matured story (> 12 hours old) with heat >= 80%
	matureStory := &db.ClusterableArticleRecord{
		ID:                  "mature_1",
		Title:               "CrowdStrike Post-Mortem Identifies Null Pointer in Kernel Driver",
		Vertical:            "content_software",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.80,
		AudienceInterestPct: 88.0,
		CommentsCount:       150,
		Embedding:           []float32{0.0, 1.0, 0.0},
		ExtractedAt:         time.Now().UTC().Add(-14 * time.Hour), // 14h old
	}

	clustersMature := engine.FormClusters([]*db.ClusterableArticleRecord{matureStory}, nil, nil)
	if len(clustersMature) != 1 {
		t.Fatalf("Expected 1 cluster")
	}
	if clustersMature[0].Status != "READY_TO_SYNTHESIZE" {
		t.Fatalf("Mature cluster (14h old, heat >= 80) should be READY_TO_SYNTHESIZE, got %s", clustersMature[0].Status)
	}

	// Case 3: Fast-Track Emergency Story (StoryGravity >= 0.85)
	emergencyStory := &db.ClusterableArticleRecord{
		ID:                  "emerg_1",
		Title:               "Critical Zero-Day in OpenSSH Allows Remote Root Compromise",
		Vertical:            "content_software",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.95, // Tier 1 emergency
		AudienceInterestPct: 95.0,
		CommentsCount:       80,
		Embedding:           []float32{0.0, 0.0, 1.0},
		ExtractedAt:         time.Now().UTC().Add(-3 * time.Hour), // 3h old (> 2h fast track)
	}

	clustersEmergency := engine.FormClusters([]*db.ClusterableArticleRecord{emergencyStory}, nil, nil)
	if len(clustersEmergency) != 1 {
		t.Fatalf("Expected 1 cluster")
	}
	if clustersEmergency[0].Status != "READY_TO_SYNTHESIZE" {
		t.Fatalf("Emergency story should fast-track after 2 hours to READY_TO_SYNTHESIZE, got %s", clustersEmergency[0].Status)
	}
}

// TestClusteringServiceEndToEnd tests Service with MemoryStore
func TestClusteringServiceEndToEnd(t *testing.T) {
	ctx := context.Background()
	store := db.NewMemoryStore()

	// Ingest test articles
	extractedAt := time.Now().UTC().Add(-15 * time.Hour)
	articles := []*db.ArticleRecord{
		{
			ID:            "art_test_1",
			SourceCode:    "techcrunch",
			Vertical:      "content_ai",
			Title:         "Anthropic Debuts Claude 3.7 Hybrid Reasoning Engine",
			URL:           "https://techcrunch.com/anthropic-claude-3-7",
			Score:         120,
			CommentsCount: 45,
			ExtractedAt:   extractedAt,
		},
		{
			ID:            "art_test_2",
			SourceCode:    "theverge",
			Vertical:      "content_ai",
			Title:         "Claude 3.7 Sonnet Combines Instant Responses With Thinking Budget",
			URL:           "https://theverge.com/claude-3-7-thinking",
			Score:         85,
			CommentsCount: 30,
			ExtractedAt:   extractedAt.Add(30 * time.Minute),
		},
	}

	_, _, err := store.UpsertArticles(ctx, articles)
	if err != nil {
		t.Fatalf("UpsertArticles failed: %v", err)
	}

	// Ingest Jev evaluations
	err = store.UpsertJevEvaluation(ctx, &db.JevArticleEvaluation{
		ArticleID:             "art_test_1",
		SignalRole:            "ground_truth_news",
		DetectedArchetype:     "model_release_benchmark_breakthrough",
		AudienceInterestScore: 1.8,
		AudienceInterestPct:   90.0,
		StoryGravity:          0.85,
		PassedPrefilter:       true,
		EvaluatedAt:           time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("UpsertJevEvaluation 1 failed: %v", err)
	}

	err = store.UpsertJevEvaluation(ctx, &db.JevArticleEvaluation{
		ArticleID:             "art_test_2",
		SignalRole:            "ground_truth_news",
		DetectedArchetype:     "model_release_benchmark_breakthrough",
		AudienceInterestScore: 1.7,
		AudienceInterestPct:   85.0,
		StoryGravity:          0.75,
		PassedPrefilter:       true,
		EvaluatedAt:           time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("UpsertJevEvaluation 2 failed: %v", err)
	}

	// Ingest embeddings (close cosine similarity)
	_ = store.SaveArticleEmbedding(ctx, &db.ArticleEmbeddingRecord{
		ArticleID: "art_test_1",
		Embedding: []float32{0.95, 0.1, 0.0},
		Model:     "gemini-embedding-2",
		CreatedAt: time.Now().UTC(),
	})

	_ = store.SaveArticleEmbedding(ctx, &db.ArticleEmbeddingRecord{
		ArticleID: "art_test_2",
		Embedding: []float32{0.94, 0.12, 0.0},
		Model:     "gemini-embedding-2",
		CreatedAt: time.Now().UTC(),
	})

	cfg := DefaultConfig()
	svc := NewService(store, cfg, nil, nil)

	if err := svc.RunCycle(ctx); err != nil {
		t.Fatalf("RunCycle failed: %v", err)
	}

	// Verify Staged Dossiers
	dossiers, err := store.GetStagedDossiers(ctx, "content_ai", "", 10)
	if err != nil {
		t.Fatalf("GetStagedDossiers failed: %v", err)
	}

	if len(dossiers) != 1 {
		t.Fatalf("Expected 1 staged dossier, got %d", len(dossiers))
	}

	d := dossiers[0]
	if d.ArticleCount != 2 {
		t.Fatalf("Expected 2 articles in dossier, got %d", d.ArticleCount)
	}
	if d.Status != "READY_TO_SYNTHESIZE" {
		t.Fatalf("Expected status READY_TO_SYNTHESIZE, got %s", d.Status)
	}
}

// TestEngine_AnchorSeedInvariantsAndMaturationGating validates:
// 1. reddit_* and bsky_* are strictly blocked from being anchor seeds
// 2. twitter_* is blocked unless tier == "X1"
// 3. clusters without TradeAnchors remain STAGED
// 4. clusters with interest < 70 remain STAGED
func TestEngine_AnchorSeedInvariantsAndMaturationGating(t *testing.T) {
	cfg := DefaultConfig()
	engine := NewEngine(cfg)

	// 1. Social sources as anchor candidates
	redditArt := &db.ClusterableArticleRecord{
		ID:                  "reddit_post_1",
		SourceCode:          "reddit_localllama",
		URL:                 "https://reddit.com/r/LocalLLaMA/comments/123",
		Title:               "Unverified leak claims Claude 4 has leaked weights",
		Vertical:            "content_ai",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.90,
		AudienceInterestPct: 95.0,
		Embedding:           []float32{1.0, 0.0, 0.0},
		ExtractedAt:         time.Now().UTC().Add(-14 * time.Hour),
	}

	bskyArt := &db.ClusterableArticleRecord{
		ID:                  "bsky_post_1",
		SourceCode:          "bsky_firehose",
		URL:                 "https://bsky.app/profile/user/post/456",
		Title:               "Bluesky rumor about OpenAI infrastructure outage",
		Vertical:            "content_ai",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.90,
		AudienceInterestPct: 95.0,
		Embedding:           []float32{0.0, 1.0, 0.0},
		ExtractedAt:         time.Now().UTC().Add(-14 * time.Hour),
	}

	twUnverified := &db.ClusterableArticleRecord{
		ID:                  "tw_unverified_1",
		SourceCode:          "twitter_stream",
		URL:                 "https://x.com/randomuser/status/789",
		Title:               "Random tweet claiming major tech merger",
		Vertical:            "content_ai",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.90,
		AudienceInterestPct: 95.0,
		Tier:                "X2", // Not official X1
		Embedding:           []float32{0.0, 0.0, 1.0},
		ExtractedAt:         time.Now().UTC().Add(-14 * time.Hour),
	}

	twOfficial := &db.ClusterableArticleRecord{
		ID:                  "tw_official_1",
		SourceCode:          "twitter_stream",
		URL:                 "https://x.com/sama/status/999",
		Title:               "Official announcement from CEO on API rate cuts",
		Vertical:            "content_ai",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.90,
		AudienceInterestPct: 95.0,
		CommentsCount:       150,
		Tier:                "X1", // Official channel
		Embedding:           []float32{0.5, 0.5, 0.0},
		ExtractedAt:         time.Now().UTC().Add(-14 * time.Hour),
	}

	// Cluster formed with only unverified social items should form ZERO clusters (no seeds allowed)
	clustersNoSeeds := engine.FormClusters([]*db.ClusterableArticleRecord{redditArt, bskyArt, twUnverified}, nil, nil)
	if len(clustersNoSeeds) != 0 {
		t.Fatalf("Expected 0 clusters from reddit, bsky, and non-X1 twitter, got %d", len(clustersNoSeeds))
	}

	// When X1 official tweet is present, it forms a cluster!
	clustersWithOfficial := engine.FormClusters([]*db.ClusterableArticleRecord{twOfficial}, nil, nil)
	if len(clustersWithOfficial) != 1 {
		t.Fatalf("Expected 1 cluster seeded by X1 official tweet, got %d", len(clustersWithOfficial))
	}
	if clustersWithOfficial[0].Status != "READY_TO_SYNTHESIZE" {
		t.Fatalf("Expected READY_TO_SYNTHESIZE for mature X1 tweet with trade anchor role, got %s", clustersWithOfficial[0].Status)
	}

	// 2. Maturation Gate: Missing Trade Anchors (e.g. only expert insider analysis)
	expertOnlySeed := &db.ClusterableArticleRecord{
		ID:                  "expert_seed_1",
		SourceCode:          "sub_strate",
		URL:                 "https://substrate.run/blog/post",
		Title:               "Deep dive into transformer quantization heuristics",
		Vertical:            "content_ai",
		SignalRole:          "expert_insider_analysis",
		StoryGravity:        0.80,
		AudienceInterestPct: 85.0,
		Embedding:           []float32{1.0, 0.0, 0.0},
		ExtractedAt:         time.Now().UTC().Add(-14 * time.Hour),
	}
	expertClusters := engine.FormClusters([]*db.ClusterableArticleRecord{expertOnlySeed}, nil, nil)
	if len(expertClusters) != 1 {
		t.Fatalf("Expected 1 cluster for expert seed")
	}
	// len(cl.Partition.TradeAnchors) is 0 because SignalRole is expert_insider_analysis
	if expertClusters[0].Status != "STAGED" {
		t.Fatalf("Cluster without TradeAnchors MUST remain STAGED, got %s", expertClusters[0].Status)
	}

	// 3. Maturation Gate: Public Interest < 70
	lowInterestSeed := &db.ClusterableArticleRecord{
		ID:                  "low_interest_1",
		SourceCode:          "reuters_rss",
		URL:                 "https://reuters.com/tech/niche",
		Title:               "Niche enterprise software update released",
		Vertical:            "content_ai",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.80,
		AudienceInterestPct: 55.0, // < 70
		Embedding:           []float32{1.0, 0.0, 0.0},
		ExtractedAt:         time.Now().UTC().Add(-14 * time.Hour),
	}
	lowInterestClusters := engine.FormClusters([]*db.ClusterableArticleRecord{lowInterestSeed}, nil, nil)
	if len(lowInterestClusters) != 1 {
		t.Fatalf("Expected 1 cluster for low interest seed")
	}
	if lowInterestClusters[0].Status != "STAGED" {
		t.Fatalf("Cluster with interest < 70 MUST remain STAGED, got %s", lowInterestClusters[0].Status)
	}

	// 4. Maturation Gate: Linked Sequel Clusters stay LINKED_ACCUMULATING
	historicalArc := []*db.StoryLifecycleRecord{
		{
			ClusterID:         "cluster_hist_1",
			CanonicalHeadline: "Federal Regulators Open Antitrust Probe Into Big Tech",
			Vertical:          "content_ai",
			FirstSeenAt:       time.Now().UTC().Add(-72 * time.Hour),
		},
	}
	sequelArt := &db.ClusterableArticleRecord{
		ID:                  "sequel_1",
		SourceCode:          "reuters_rss",
		URL:                 "https://reuters.com/tech/probe-update",
		Title:               "Federal Regulators File First Injunction in Tech Antitrust Probe",
		Vertical:            "content_ai",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.85,
		AudienceInterestPct: 90.0,
		CommentsCount:       150,
		Embedding:           []float32{1.0, 0.0, 0.0},
		ExtractedAt:         time.Now().UTC().Add(-14 * time.Hour),
	}
	linkedClusters := engine.FormClusters([]*db.ClusterableArticleRecord{sequelArt}, nil, historicalArc)
	if len(linkedClusters) != 1 {
		t.Fatalf("Expected 1 linked cluster")
	}
	if !linkedClusters[0].IsLinked {
		t.Fatalf("Expected cluster to be marked IsLinked = true")
	}
	if !linkedClusters[0].IsLinked {
		t.Fatalf("Expected cluster to be marked IsLinked = true")
	}
	if linkedClusters[0].LifecycleHorizon != "update1" || linkedClusters[0].StageSequence != 1 {
		t.Fatalf("Expected Horizon=update1 and StageSequence=1, got Horizon=%s Stage=%d",
			linkedClusters[0].LifecycleHorizon, linkedClusters[0].StageSequence)
	}
	if linkedClusters[0].ParentClusterID != "cluster_hist_1" {
		t.Fatalf("Expected ParentClusterID = cluster_hist_1, got %s", linkedClusters[0].ParentClusterID)
	}
}

func TestEngine_LinkerActivatesOnceCardIsFormed(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaturationHours = 12
	engine := NewEngine(cfg)

	primarySeed := &db.ClusterableArticleRecord{
		ID:                  "primary_art_1",
		SourceCode:          "reuters_rss",
		URL:                 "https://reuters.com/tech/anime-announce",
		Title:               "Studio Mappa Announces Chainsaw Man Season 2 Release Date",
		Vertical:            "entertainment_production",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.85,
		AudienceInterestPct: 92.0,
		Embedding:           []float32{1.0, 0.0, 0.0},
		ExtractedAt:         time.Now().UTC().Add(-6 * time.Hour),
	}

	followUpArt := &db.ClusterableArticleRecord{
		ID:                  "follow_art_2",
		SourceCode:          "variety_rss",
		URL:                 "https://variety.com/anime/mappa-chainsaw",
		Title:               "Studio Mappa Chainsaw Man Season 2 Cast and Director Details",
		Vertical:            "entertainment_production",
		SignalRole:          "ground_truth_news",
		StoryGravity:        0.80,
		AudienceInterestPct: 88.0,
		Embedding:           []float32{0.99, 0.01, 0.0},
		ExtractedAt:         time.Now().UTC().Add(-2 * time.Hour),
	}

	// Case A: Before card is formed (cluster is unsealed / in progress)
	// Follow-up article MUST merge into the primary cluster!
	unsealedDossier := &db.StagedDossierRecord{
		ClusterID:           "cluster_anime_active",
		SeedArticleID:       primarySeed.ID,
		CanonicalHeadline:   primarySeed.Title,
		Vertical:            primarySeed.Vertical,
		HeatScore:           82.0,
		AudienceInterestPct: 92.0,
		MaxInterest:         92.0,
		AvgInterest:         92.0,
		ArticleCount:        1,
		MemberArticleIDs:    []string{primarySeed.ID},
		Status:              "STAGED",
		ActiveCardID:        "", // NO card formed yet!
		CreatedAt:           time.Now().UTC().Add(-6 * time.Hour),
		UpdatedAt:           time.Now().UTC().Add(-6 * time.Hour),
	}

	clustersCaseA := engine.FormClusters(
		[]*db.ClusterableArticleRecord{primarySeed, followUpArt},
		[]*db.StagedDossierRecord{unsealedDossier},
		nil,
	)

	if len(clustersCaseA) != 1 {
		t.Fatalf("Case A: Expected 1 merged cluster, got %d", len(clustersCaseA))
	}
	if len(clustersCaseA[0].MemberArticleIDs) != 2 {
		t.Fatalf("Case A: Expected 2 member articles in active cluster, got %d", len(clustersCaseA[0].MemberArticleIDs))
	}
	if clustersCaseA[0].IsLinked {
		t.Fatalf("Case A: Active cluster before card formation must NOT be linked")
	}

	// Case B: Once card IS formed (cluster has ActiveCardID set and is SYNTHESIZED)
	// Primary cluster is sealed! The linker MUST activate and create a linked sequel cluster!
	sealedDossier := &db.StagedDossierRecord{
		ClusterID:           "cluster_anime_sealed",
		SeedArticleID:       primarySeed.ID,
		CanonicalHeadline:   primarySeed.Title,
		Vertical:            primarySeed.Vertical,
		HeatScore:           88.0,
		AudienceInterestPct: 92.0,
		MaxInterest:         92.0,
		AvgInterest:         92.0,
		ArticleCount:        1,
		MemberArticleIDs:    []string{primarySeed.ID},
		Status:              "SYNTHESIZED",
		ActiveCardID:        "card_breaking_anime_001", // CARD IS FORMED!
		LifecycleHorizon:    "breaking",
		StageSequence:       0,
		CreatedAt:           time.Now().UTC().Add(-6 * time.Hour),
		UpdatedAt:           time.Now().UTC().Add(-6 * time.Hour),
	}

	clustersCaseB := engine.FormClusters(
		[]*db.ClusterableArticleRecord{primarySeed, followUpArt},
		[]*db.StagedDossierRecord{sealedDossier},
		nil,
	)

	if len(clustersCaseB) != 2 {
		t.Fatalf("Case B: Expected 2 clusters (sealed + sequel), got %d", len(clustersCaseB))
	}

	var sequelCluster *ClusterResult
	for _, cl := range clustersCaseB {
		if cl.ClusterID != sealedDossier.ClusterID {
			sequelCluster = cl
			break
		}
	}

	if sequelCluster == nil {
		t.Fatalf("Case B: Expected to find newly formed sequel cluster")
	}
	if !sequelCluster.IsLinked {
		t.Fatalf("Case B: Expected sequel cluster to be marked IsLinked = true")
	}
	if sequelCluster.ParentClusterID != sealedDossier.ClusterID {
		t.Fatalf("Case B: Expected ParentClusterID = %s, got %s", sealedDossier.ClusterID, sequelCluster.ParentClusterID)
	}
	if sequelCluster.StageSequence != 1 {
		t.Fatalf("Case B: Expected StageSequence = 1, got %d", sequelCluster.StageSequence)
	}
	if sequelCluster.LifecycleHorizon != "update1" {
		t.Fatalf("Case B: Expected LifecycleHorizon = update1, got %s", sequelCluster.LifecycleHorizon)
	}
}

func TestEngine_MaterialDeltaThresholdReSynthesis(t *testing.T) {
	cfg := DefaultConfig()
	engine := NewEngine(cfg)

	vec1 := []float32{1.0, 0.0, 0.0}

	// 1. Existing synthesized cluster (12h maturation reached, candidate card pre-computed)
	now := time.Now().UTC()
	primarySeed := &db.ClusterableArticleRecord{
		ID:                  "art_tech_001",
		Title:               "OpenAI CEO Announces Strategic AI Infrastructure Pivot",
		Vertical:            "content_ai",
		Embedding:           vec1,
		StoryGravity:        0.90,
		AudienceInterestPct: 92.0,
		SignalRole:          "ground_truth_news",
		Tier:                "T1",
		ExtractedAt:         now.Add(-14 * time.Hour),
	}

	synthesizedDossier := &db.StagedDossierRecord{
		ClusterID:           "cluster_openai_001",
		SeedArticleID:       primarySeed.ID,
		CanonicalHeadline:   primarySeed.Title,
		Vertical:            primarySeed.Vertical,
		HeatScore:           88.0,
		AudienceInterestPct: 92.0,
		MaxInterest:         92.0,
		AvgInterest:         92.0,
		ArticleCount:        1,
		MemberArticleIDs:    []string{primarySeed.ID},
		Status:              "SYNTHESIZED",
		ActiveCardID:        "card_candidate_001",
		LifecycleHorizon:    "breaking",
		StageSequence:       0,
		NeedsReSynthesis:    false,
		CreatedAt:           time.Now().UTC().Add(-14 * time.Hour),
		UpdatedAt:           time.Now().UTC().Add(-2 * time.Hour),
	}

	// Case 1: Routine follow-up article arrives with NO friction disruption (e.g. duplicate wire commentary)
	routineWire := &db.ClusterableArticleRecord{
		ID:                  "art_tech_wire_002",
		Title:               "Analysts Discuss OpenAI Strategic AI Infrastructure Plans",
		Vertical:            "content_ai",
		Embedding:           vec1,
		StoryGravity:        0.45,
		AudienceInterestPct: 40.0,
		SignalRole:          "wire_coverage",
		Tier:                "T2",
	}

	clustersRoutine := engine.FormClusters(
		[]*db.ClusterableArticleRecord{primarySeed, routineWire},
		[]*db.StagedDossierRecord{synthesizedDossier},
		nil,
	)
	if len(clustersRoutine) == 0 {
		t.Fatalf("Expected active cluster to remain present")
	}
	if clustersRoutine[0].NeedsReSynthesis {
		t.Fatalf("Routine wire should NOT trigger NeedsReSynthesis")
	}
	if clustersRoutine[0].Status != "SYNTHESIZED" {
		t.Fatalf("Cluster status should remain SYNTHESIZED for routine wire, got %s", clustersRoutine[0].Status)
	}

	// Case 2: Material Delta! A verified Tier-1 trade anchor breaks news that CEO abruptly RESIGNS / injunction filed
	breakingDisruption := &db.ClusterableArticleRecord{
		ID:                  "art_tech_disrupt_003",
		Title:               "OpenAI CEO Abruptly Resigns Following Board Showdown",
		Vertical:            "content_ai",
		Embedding:           vec1,
		StoryGravity:        0.95,
		AudienceInterestPct: 98.0,
		SignalRole:          "ground_truth_news",
		Tier:                "T1",
		ExtractedAt:         now.Add(-2 * time.Hour),
	}

	clustersDisrupted := engine.FormClusters(
		[]*db.ClusterableArticleRecord{primarySeed, breakingDisruption},
		[]*db.StagedDossierRecord{synthesizedDossier},
		nil,
	)

	var targetCluster *ClusterResult
	for _, cl := range clustersDisrupted {
		if cl.ClusterID == synthesizedDossier.ClusterID {
			targetCluster = cl
			break
		}
	}
	if targetCluster == nil {
		t.Fatalf("Expected to find cluster %s", synthesizedDossier.ClusterID)
	}
	if !targetCluster.NeedsReSynthesis {
		t.Fatalf("Material disruption (resigns) MUST set NeedsReSynthesis = true")
	}
	if targetCluster.Status != "READY_TO_SYNTHESIZE" {
		t.Fatalf("Material disruption MUST transition status to READY_TO_SYNTHESIZE, got %s", targetCluster.Status)
	}
	if len(targetCluster.Partition.TradeAnchors) == 0 {
		t.Fatalf("Disruptive trade anchor should be absorbed into TradeAnchors partition")
	}
}
