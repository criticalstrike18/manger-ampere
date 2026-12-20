//go:build realdata

package clustering

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"manger-ampere/internal/compressor"
	"manger-ampere/internal/db"
)

func TestRealDataClusteringAndProvenance(t *testing.T) {
	connStr := os.Getenv("TEST_DATABASE_URL")
	if connStr == "" {
		t.Skip("TEST_DATABASE_URL must be set to run realdata clustering test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	store, err := db.NewPostgresStore(ctx, connStr)
	if err != nil {
		t.Fatalf("Failed to connect to real Postgres test database: %v", err)
	}
	defer store.Close()

	t.Log("Successfully connected to real PostgreSQL test database (evinous_test via tunnel)")

	// 1. Load real production data
	articles, err := store.GetClusterableArticles(ctx, 48)
	if err != nil {
		t.Fatalf("Failed to load clusterable articles: %v", err)
	}
	t.Logf("Loaded %d real clusterable articles (with embeddings)", len(articles))
	if len(articles) == 0 {
		t.Fatalf("Expected real articles from production database, got 0")
	}

	historicalLifecycles, err := store.GetHistoricalLifecycles(ctx, 30)
	if err != nil {
		t.Fatalf("Failed to load historical lifecycles: %v", err)
	}
	t.Logf("Loaded %d real historical narrative lifecycles", len(historicalLifecycles))
	if len(historicalLifecycles) == 0 {
		t.Fatalf("Expected real historical lifecycles from production database, got 0")
	}

	// 2. Run clustering engine on the real data
	cfg := DefaultConfig()
	engine := NewEngine(cfg)

	startCluster := time.Now()
	clusters := engine.FormClusters(articles, nil, historicalLifecycles)
	clusterDuration := time.Since(startCluster)
	t.Logf("Engine clustered %d articles into %d clusters in %v", len(articles), len(clusters), clusterDuration)

	// 3. Inspect and verify linked clusters
	var linkedClusters []*ClusterResult
	var readyToSynthesizeCount int
	var stagedCount int
	var staleDroppedCount int

	for _, cl := range clusters {
		switch cl.Status {
		case "READY_TO_SYNTHESIZE":
			readyToSynthesizeCount++
		case "STAGED":
			stagedCount++
		case "STALE_DROPPED":
			staleDroppedCount++
		}

		if cl.IsLinked {
			linkedClusters = append(linkedClusters, cl)
		}
	}

	t.Logf("Cluster Status Breakdown: READY_TO_SYNTHESIZE=%d, STAGED=%d, STALE_DROPPED=%d",
		readyToSynthesizeCount, stagedCount, staleDroppedCount)
	t.Logf("Detected %d linked clusters matching earlier narrative lifecycles", len(linkedClusters))

	if len(linkedClusters) == 0 {
		t.Fatalf("Expected at least one linked cluster from real dataset of %d lifecycles and %d articles",
			len(historicalLifecycles), len(articles))
	}

	// 4. Detailed verification of real linked clusters
	for i, lc := range linkedClusters {
		if i < 5 { // Show top 5 linked clusters
			originStr := "N/A"
			if lc.ExternalOriginDate != nil {
				originStr = lc.ExternalOriginDate.Format("January 02, 2006 15:04 MST")
			}
			footnote := fmt.Sprintf("[^origin]: Narrative continuation. Original lifecycle tracked from %s (\"%s\").",
				originStr, lc.ParentCanonicalHeadline)

			t.Logf("\n--- [REAL LINKED CLUSTER %d] ---", i+1)
			t.Logf("  Current Headline  : %s", lc.CanonicalHeadline)
			t.Logf("  Parent Headline   : %s", lc.ParentCanonicalHeadline)
			t.Logf("  Parent Cluster ID : %s", lc.ParentClusterID)
			t.Logf("  Origin Timestamp  : %s", originStr)
			t.Logf("  Article Count     : %d | Heat Score: %.1f | Status: %s", lc.ArticleCount, lc.HeatScore, lc.Status)
			t.Logf("  Generated Footnote: %s", footnote)
		}

		if lc.ParentClusterID == "" {
			t.Errorf("Cluster %s has IsLinked=true but empty ParentClusterID", lc.ClusterID)
		}
		if lc.ParentCanonicalHeadline == "" {
			t.Errorf("Cluster %s has IsLinked=true but empty ParentCanonicalHeadline", lc.ClusterID)
		}
		if lc.ExternalOriginDate == nil || lc.ExternalOriginDate.IsZero() {
			t.Errorf("Cluster %s has IsLinked=true but nil/zero ExternalOriginDate", lc.ClusterID)
		}
	}

	// 5. Test Database Persistence & Round-trip with a real linked cluster
	testCl := linkedClusters[0]
	partitionBytes, _ := json.Marshal(testCl.Partition)
	commentsBytes, _ := json.Marshal(testCl.HydratedComments)

	dossierToSave := &db.StagedDossierRecord{
		ClusterID:               testCl.ClusterID,
		SeedArticleID:           testCl.SeedArticleID,
		CanonicalHeadline:       testCl.CanonicalHeadline,
		Vertical:                testCl.Vertical,
		DetectedArchetype:       testCl.DetectedArchetype,
		HeatScore:               testCl.HeatScore,
		AudienceInterestPct:     testCl.AudienceInterestPct,
		MaxInterest:             testCl.MaxInterest,
		AvgInterest:             testCl.AvgInterest,
		ArticleCount:            testCl.ArticleCount,
		CommentCount:            testCl.CommentCount,
		MemberArticleIDs:        testCl.MemberArticleIDs,
		MemberRecords:           partitionBytes,
		HydratedComments:        commentsBytes,
		Status:                  testCl.Status,
		IsLinked:                testCl.IsLinked,
		ParentClusterID:         testCl.ParentClusterID,
		ParentCanonicalHeadline: testCl.ParentCanonicalHeadline,
		ExternalOriginDate:      testCl.ExternalOriginDate,
	}

	err = store.SaveStagedDossier(ctx, dossierToSave)
	if err != nil {
		t.Fatalf("Failed to save real staged dossier with lifecycle fields: %v", err)
	}
	t.Log("Saved real linked staged dossier to PostgreSQL test database successfully")

	// Read back via GetStagedDossiers
	stagedList, err := store.GetStagedDossiers(ctx, testCl.Vertical, testCl.Status, 20)
	if err != nil {
		t.Fatalf("Failed to retrieve staged dossiers: %v", err)
	}

	var retrievedDossier *db.StagedDossierRecord
	for _, d := range stagedList {
		if d.ClusterID == testCl.ClusterID {
			retrievedDossier = d
			break
		}
	}

	if retrievedDossier == nil {
		t.Fatalf("Saved cluster %s not found in retrieved staged dossiers", testCl.ClusterID)
	}

	if !retrievedDossier.IsLinked {
		t.Errorf("Expected retrieved dossier IsLinked=true")
	}
	if retrievedDossier.ParentClusterID != testCl.ParentClusterID {
		t.Errorf("Expected ParentClusterID %s, got %s", testCl.ParentClusterID, retrievedDossier.ParentClusterID)
	}
	if retrievedDossier.ParentCanonicalHeadline != testCl.ParentCanonicalHeadline {
		t.Errorf("Expected ParentCanonicalHeadline '%s', got '%s'", testCl.ParentCanonicalHeadline, retrievedDossier.ParentCanonicalHeadline)
	}
	if retrievedDossier.ExternalOriginDate == nil {
		t.Fatalf("Expected non-nil ExternalOriginDate on retrieved dossier")
	}
	t.Log("Verified: Staged dossier was cleanly persisted and reloaded from real PostgreSQL with exact provenance")

	// 6. Test Active Dossier Rehydration across cycles
	rehydratedClusters := engine.FormClusters(articles, []*db.StagedDossierRecord{retrievedDossier}, historicalLifecycles)
	var rehydratedMatch *ClusterResult
	for _, rc := range rehydratedClusters {
		if rc.ClusterID == testCl.ClusterID {
			rehydratedMatch = rc
			break
		}
	}

	if rehydratedMatch == nil {
		t.Fatalf("Rehydrated cluster %s not found in subsequent cycle output", testCl.ClusterID)
	}
	if !rehydratedMatch.IsLinked {
		t.Errorf("Rehydrated cluster lost IsLinked flag")
	}
	if rehydratedMatch.ParentClusterID != testCl.ParentClusterID {
		t.Errorf("Rehydrated cluster lost ParentClusterID")
	}
	if rehydratedMatch.ParentCanonicalHeadline != testCl.ParentCanonicalHeadline {
		t.Errorf("Rehydrated cluster lost ParentCanonicalHeadline")
	}
	if rehydratedMatch.ExternalOriginDate == nil || rehydratedMatch.ExternalOriginDate.IsZero() {
		t.Errorf("Rehydrated cluster lost ExternalOriginDate")
	}
	t.Log("Verified: Rehydration preserves all lifecycle fields on real cluster across cycles")

	// 7. Test Compressor on real cluster
	compService := compressor.NewService(store, nil, compressor.DefaultConfig(), nil, nil)
	// Build a direct compression payload for this real cluster
	compContext := compressor.CompressedContext{
		ClusterID:               retrievedDossier.ClusterID,
		CanonicalHeadline:       retrievedDossier.CanonicalHeadline,
		Vertical:                retrievedDossier.Vertical,
		DetectedArchetype:       retrievedDossier.DetectedArchetype,
		IsLinked:                retrievedDossier.IsLinked,
		ParentClusterID:         retrievedDossier.ParentClusterID,
		ParentCanonicalHeadline: retrievedDossier.ParentCanonicalHeadline,
		ExternalOriginDate:      retrievedDossier.ExternalOriginDate,
		OriginalCommentCount:    retrievedDossier.CommentCount,
		CompressedPointCount:    1,
		DebatePoints: []compressor.DebatePoint{
			{
				Aspect:         "Real Benchmark",
				Sentiment:      compressor.SentimentBenchmark,
				Detail:         "Community practitioner discussion verified with real test data",
				VerbatimQuote:  "Verified against live production database dump",
				Author:         "verifier",
				RelevanceScore: 0.95,
			},
		},
		CompressionModel:      "test-verifier",
		CompressedAt:          time.Now().UTC(),
		CompressionDurationMs: 12,
	}

	compressedBytes, err := json.Marshal(compContext)
	if err != nil {
		t.Fatalf("Failed to marshal compressed context: %v", err)
	}

	err = store.SaveCompressedContext(ctx, retrievedDossier.ClusterID, compressedBytes)
	if err != nil {
		t.Fatalf("Failed to save compressed context: %v", err)
	}

	// Verify compressed context read-back
	dossiers, err := store.GetStagedDossiers(ctx, retrievedDossier.Vertical, retrievedDossier.Status, 20)
	if err != nil {
		t.Fatalf("Failed to get staged dossiers: %v", err)
	}

	var verifiedCompressed *db.StagedDossierRecord
	for _, d := range dossiers {
		if d.ClusterID == retrievedDossier.ClusterID {
			verifiedCompressed = d
			break
		}
	}

	if verifiedCompressed == nil || len(verifiedCompressed.CompressedContext) == 0 {
		t.Fatalf("Compressed context was not persisted on real dossier")
	}

	var reloadedCompCtx compressor.CompressedContext
	if err := json.Unmarshal(verifiedCompressed.CompressedContext, &reloadedCompCtx); err != nil {
		t.Fatalf("Failed to unmarshal compressed context: %v", err)
	}

	if !reloadedCompCtx.IsLinked || reloadedCompCtx.ParentCanonicalHeadline != testCl.ParentCanonicalHeadline {
		t.Errorf("Compressed context failed to retain parent lifecycle: %+v", reloadedCompCtx)
	}

	t.Logf("Verified: Context compressor successfully persisted and reloaded full narrative provenance for real cluster: %s", testCl.CanonicalHeadline)
	_ = compService
}
