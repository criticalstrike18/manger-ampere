package db

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestQueueLifecycleAndReconciliation(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()

	// 1. Sync source catalog
	sources := []Source{
		{
			SourceCode:           "twitter_x",
			Vertical:             "ai",
			Target:               "sama",
			Name:                 "Sam Altman",
			CheckIntervalSeconds: 3600,
			RateDelayMs:          1500,
			Priority:             10,
		},
		{
			SourceCode:           "reddit",
			Vertical:             "ai",
			Target:               "LocalLLaMA",
			Name:                 "LocalLLaMA",
			CheckIntervalSeconds: 1800,
			RateDelayMs:          2000,
			Priority:             8,
		},
	}

	if err := store.SyncSources(ctx, sources); err != nil {
		t.Fatalf("SyncSources failed: %v", err)
	}

	// 2. Enqueue due non-twitter sources
	enqueued, err := store.EnqueueDueSources(ctx)
	if err != nil || enqueued != 1 {
		t.Fatalf("Expected 1 enqueued non-twitter task, got %d (err: %v)", enqueued, err)
	}

	// 2b. Test Twitter pre-flight methods
	dueTw, err := store.GetDueTwitterSources(ctx)
	if err != nil || len(dueTw) != 1 {
		t.Fatalf("Expected 1 due Twitter source, got %d (err: %v)", len(dueTw), err)
	}
	if err := store.EnqueueSource(ctx, dueTw[0]); err != nil {
		t.Fatalf("EnqueueSource failed: %v", err)
	}

	// 3. Lease a task
	task, err := store.LeaseNextTask(ctx, "worker-01", nil, 60*time.Second)
	if err != nil || task == nil {
		t.Fatalf("Expected leased task, got %v (err: %v)", task, err)
	}
	if task.Status != "LEASED" || task.LeasedToNodeID != "worker-01" {
		t.Fatalf("Task lease metadata invalid: status=%s, node=%s", task.Status, task.LeasedToNodeID)
	}

	// 4. Simulate a GitLab CI/CD restart: ReconcileStartupQueue
	// The in-flight LEASED task must be reset to READY so it's not orphaned!
	if err := store.ReconcileStartupQueue(ctx); err != nil {
		t.Fatalf("ReconcileStartupQueue failed: %v", err)
	}

	// Verify task is back in READY state and can be leased again
	reclaimedTask, err := store.LeaseNextTask(ctx, "worker-02", nil, 60*time.Second)
	if err != nil || reclaimedTask == nil {
		t.Fatalf("Expected reclaimed task after restart reconciliation, got nil (err: %v)", err)
	}
	if reclaimedTask.Status != "LEASED" || reclaimedTask.LeasedToNodeID != "worker-02" {
		t.Fatalf("Reclaimed task metadata invalid: status=%s, node=%s", reclaimedTask.Status, reclaimedTask.LeasedToNodeID)
	}

	// 5. Test TouchSource
	if err := store.TouchSource(ctx, dueTw[0].ID, 7978); err != nil {
		t.Fatalf("TouchSource failed: %v", err)
	}
	activeSources, _ := store.GetActiveSources(ctx)
	for _, as := range activeSources {
		if as.SourceCode == "twitter_x" && as.SinceTimestamp != 7978 {
			t.Fatalf("Expected Twitter since_timestamp 7978, got %d", as.SinceTimestamp)
		}
	}
}

func TestRequeueUnfinished(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()

	parent := &QueueTask{
		ID:          uuid.New(),
		SourceID:    1,
		SourceCode:  "generic_rss",
		Vertical:    "tech",
		Priority:    5,
		RateDelayMs: 1000,
	}

	urls := []string{
		"https://example.com/1",
		"https://example.com/2",
		"https://example.com/3",
		"https://example.com/4",
		"https://example.com/5",
		"https://example.com/6",
		"https://example.com/7",
	}

	err := store.RequeueUnfinished(ctx, parent, urls)
	if err != nil {
		t.Fatalf("RequeueUnfinished failed: %v", err)
	}

	// 7 URLs with chunk size 4 should produce 2 tasks (4 + 3)
	pending, _, _, err := store.GetQueueCounts(ctx)
	if err != nil || pending != 2 {
		t.Fatalf("Expected 2 micro-batched pending tasks, got %d (err: %v)", pending, err)
	}
}

func TestArticleAndCommentDeduplicationAndInPlaceUpdate(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()

	// 1. Initial ingestion of Reddit thread
	initialArticle := &ArticleRecord{
		ID:            "t3_thread123",
		SourceCode:    "reddit",
		Vertical:      "content_ai",
		Title:         "Llama 4 Release Discussion",
		URL:           "https://reddit.com/r/LocalLLaMA/comments/thread123",
		Score:         100,
		CommentsCount: 15,
		Content:       "Initial thoughts on the benchmarks.",
		Metadata:      map[string]string{"flair": "Discussion"},
	}

	newCount, updatedCount, err := store.UpsertArticles(ctx, []*ArticleRecord{initialArticle})
	if err != nil {
		t.Fatalf("UpsertArticles failed: %v", err)
	}
	if newCount != 1 || updatedCount != 0 {
		t.Fatalf("Expected 1 new, 0 updated, got new=%d, updated=%d", newCount, updatedCount)
	}

	// Initial comments
	comm1 := &CommentRecord{
		ID:        "t1_c1",
		ArticleID: "t3_thread123",
		Author:    "userA",
		Body:      "Impressive throughput on single GPU.",
		Score:     10,
	}
	comm2 := &CommentRecord{
		ID:        "t1_c2",
		ArticleID: "t3_thread123",
		Author:    "userB",
		Body:      "Quantization results are looking solid.",
		Score:     5,
	}
	if err := store.InsertComments(ctx, []*CommentRecord{comm1, comm2}); err != nil {
		t.Fatalf("InsertComments failed: %v", err)
	}

	// 2. Re-scraping the thread 6 hours later:
	// - Score has risen from 100 to 450
	// - Comments count has risen from 15 to 80
	// - Original post was edited by author with benchmark table
	// - Comment 1 score increased from 10 to 95
	// - Comment 3 is net-new
	updatedArticle := &ArticleRecord{
		ID:            "t3_thread123",
		SourceCode:    "reddit",
		Vertical:      "content_ai",
		Title:         "Llama 4 Release Discussion",
		URL:           "https://reddit.com/r/LocalLLaMA/comments/thread123",
		Score:         450,
		CommentsCount: 80,
		Content:       "Initial thoughts on the benchmarks.\n\nEDIT: Added FP8 vs INT4 latency numbers.",
		Metadata:      map[string]string{"flair": "Discussion", "verified": "true"},
	}

	newCount2, updatedCount2, err := store.UpsertArticles(ctx, []*ArticleRecord{updatedArticle})
	if err != nil {
		t.Fatalf("Second UpsertArticles failed: %v", err)
	}
	if newCount2 != 0 || updatedCount2 != 1 {
		t.Fatalf("Expected 0 new, 1 updated on re-crawl, got new=%d, updated=%d", newCount2, updatedCount2)
	}

	// Verify in-place update of thread
	stats, _ := store.GetStats(ctx)
	if stats.RawDataRows != 1 {
		t.Fatalf("Expected total articles to strictly remain 1, got %d", stats.RawDataRows)
	}

	persistedArticle := store.articles["t3_thread123"]
	if persistedArticle.Score != 450 {
		t.Errorf("Expected updated score 450, got %d", persistedArticle.Score)
	}
	if persistedArticle.CommentsCount != 80 {
		t.Errorf("Expected updated comments count 80, got %d", persistedArticle.CommentsCount)
	}
	if persistedArticle.Metadata["verified"] != "true" {
		t.Errorf("Expected merged metadata verified=true")
	}
	if !strings.Contains(persistedArticle.Content, "EDIT: Added FP8") {
		t.Errorf("Expected updated content to be reflected in-place")
	}

	// Re-inserting updated comment 1 + new comment 3
	updatedComm1 := &CommentRecord{
		ID:        "t1_c1",
		ArticleID: "t3_thread123",
		Author:    "userA",
		Body:      "Impressive throughput on single GPU.",
		Score:     95,
	}
	comm3 := &CommentRecord{
		ID:        "t1_c3",
		ArticleID: "t3_thread123",
		Author:    "userC",
		Body:      "Has anyone tested with vLLM engine yet?",
		Score:     8,
	}

	if err := store.InsertComments(ctx, []*CommentRecord{updatedComm1, comm3}); err != nil {
		t.Fatalf("InsertComments update failed: %v", err)
	}

	if len(store.comments) != 3 {
		t.Fatalf("Expected exactly 3 unique comments, got %d", len(store.comments))
	}
	if store.comments["t1_c1"].Score != 95 {
		t.Errorf("Expected comment 1 score to update to 95, got %d", store.comments["t1_c1"].Score)
	}
}

func TestIntelligencePipelineSchemaAndStore(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()

	// 1. Verify EnsureSchema runs cleanly
	if err := store.EnsureSchema(ctx); err != nil {
		t.Fatalf("EnsureSchema failed: %v", err)
	}

	// 2. Ingest two candidate articles
	art1 := &ArticleRecord{
		ID:          "art_001",
		SourceCode:  "techcrunch",
		Vertical:    "ai",
		Title:       "Anthropic announces Claude 3.7 Sonnet Hybrid Reasoning",
		URL:         "https://techcrunch.com/2026/02/claude-3-7-sonnet",
		Content:     "Anthropic released Claude 3.7 Sonnet with hybrid reasoning capabilities.",
		ExtractedAt: time.Now().UTC(),
	}
	art2 := &ArticleRecord{
		ID:          "art_002",
		SourceCode:  "hacker_news",
		Vertical:    "tech",
		Title:       "Show HN: Fast SQLite in memory",
		URL:         "https://news.ycombinator.com/item?id=9999",
		Content:     "A lightweight SQLite implementation.",
		ExtractedAt: time.Now().UTC().Add(-5 * time.Minute),
	}

	_, _, err := store.UpsertArticles(ctx, []*ArticleRecord{art1, art2})
	if err != nil {
		t.Fatalf("UpsertArticles failed: %v", err)
	}

	// 3. Test GetUnevaluatedArticles
	unevaluated, err := store.GetUnevaluatedArticles(ctx, 10)
	if err != nil {
		t.Fatalf("GetUnevaluatedArticles failed: %v", err)
	}
	if len(unevaluated) != 2 {
		t.Fatalf("Expected 2 unevaluated articles, got %d", len(unevaluated))
	}

	// 4. Upsert Jev System One evaluation:
	// art1 passes pre-filter (signal role: hard_evidence, gravity 0.85)
	// art2 dropped (signal role: echo_noise, passed=false)
	eval1 := &JevArticleEvaluation{
		ArticleID:                "art_001",
		SignalRole:               "hard_evidence",
		DetectedArchetype:        "breakthrough",
		AudienceInterestScore:    88.5,
		AudienceInterestPct:      94.2,
		StoryGravity:             0.85,
		HasClaimVsRealityTension: 0.70,
		PassedPrefilter:          true,
	}
	eval2 := &JevArticleEvaluation{
		ArticleID:                "art_002",
		SignalRole:               "echo_noise",
		DetectedArchetype:        "vendor_pr",
		AudienceInterestScore:    30.0,
		AudienceInterestPct:      35.0,
		StoryGravity:             0.20,
		HasClaimVsRealityTension: 0.10,
		PassedPrefilter:          false,
		DropReason:               "low_gravity_noise",
	}

	if err := store.UpsertJevEvaluation(ctx, eval1); err != nil {
		t.Fatalf("UpsertJevEvaluation for art1 failed: %v", err)
	}
	if err := store.UpsertJevEvaluation(ctx, eval2); err != nil {
		t.Fatalf("UpsertJevEvaluation for art2 failed: %v", err)
	}

	// Verify both are now evaluated
	unevaluatedAfter, err := store.GetUnevaluatedArticles(ctx, 10)
	if err != nil {
		t.Fatalf("GetUnevaluatedArticles failed: %v", err)
	}
	if len(unevaluatedAfter) != 0 {
		t.Fatalf("Expected 0 unevaluated articles after evaluations, got %d", len(unevaluatedAfter))
	}

	// 5. Test GetUnembeddedQualifiedArticles:
	// Only art1 passed pre-filter and lacks embedding!
	unembedded, err := store.GetUnembeddedQualifiedArticles(ctx, 10)
	if err != nil {
		t.Fatalf("GetUnembeddedQualifiedArticles failed: %v", err)
	}
	if len(unembedded) != 1 || unembedded[0].ID != "art_001" {
		t.Fatalf("Expected art_001 in unembedded qualified articles, got: %v", unembedded)
	}

	// 6. Test SaveArticleEmbedding (3072 dimensions)
	dummyVec := make([]float32, 3072)
	dummyVec[0] = 0.1234
	dummyVec[3071] = -0.5678

	embRec := &ArticleEmbeddingRecord{
		ArticleID:   "art_001",
		Embedding:   dummyVec,
		Model:       "gemini-embedding-2",
		PayloadHash: "sha256:abcd1234",
	}
	if err := store.SaveArticleEmbedding(ctx, embRec); err != nil {
		t.Fatalf("SaveArticleEmbedding failed: %v", err)
	}

	// Verify art1 is no longer in unembedded backlog
	unembeddedAfter, err := store.GetUnembeddedQualifiedArticles(ctx, 10)
	if err != nil {
		t.Fatalf("GetUnembeddedQualifiedArticles failed: %v", err)
	}
	if len(unembeddedAfter) != 0 {
		t.Fatalf("Expected 0 unembedded articles after saving embedding, got %d", len(unembeddedAfter))
	}

	// Verify database stats reflect vector rows
	stats, err := store.GetStats(ctx)
	if err != nil {
		t.Fatalf("GetStats failed: %v", err)
	}
	if stats.VectorRows != 1 {
		t.Errorf("Expected 1 VectorRows, got %d", stats.VectorRows)
	}

	// 7. Test SaveStagedDossier and GetStagedDossiers with lifecycle provenance
	originTime := time.Now().UTC().Add(-72 * time.Hour)
	dossier := &StagedDossierRecord{
		ClusterID:               "cluster_claude_37_release",
		SeedArticleID:           "art_001",
		CanonicalHeadline:       "Anthropic Unveils Claude 3.7 Sonnet with Dynamic Hybrid Reasoning",
		Vertical:                "ai",
		DetectedArchetype:       "breakthrough",
		HeatScore:               92.4,
		AudienceInterestPct:     94.2,
		MaxInterest:             88.5,
		AvgInterest:             88.5,
		ArticleCount:            1,
		MemberArticleIDs:        []string{"art_001"},
		Status:                  "STAGED",
		IsLinked:                true,
		ParentClusterID:         "cluster_claude_35_launch",
		ParentCanonicalHeadline: "Anthropic Releases Claude 3.5 Sonnet",
		ExternalOriginDate:      &originTime,
	}
	if err := store.SaveStagedDossier(ctx, dossier); err != nil {
		t.Fatalf("SaveStagedDossier failed: %v", err)
	}

	staged, err := store.GetStagedDossiers(ctx, "ai", "STAGED", 10)
	if err != nil {
		t.Fatalf("GetStagedDossiers failed: %v", err)
	}
	if len(staged) != 1 || staged[0].ClusterID != "cluster_claude_37_release" {
		t.Fatalf("Expected cluster_claude_37_release in staged dossiers, got: %v", staged)
	}
	if !staged[0].IsLinked || staged[0].ParentClusterID != "cluster_claude_35_launch" || staged[0].ParentCanonicalHeadline != "Anthropic Releases Claude 3.5 Sonnet" || staged[0].ExternalOriginDate == nil {
		t.Fatalf("Expected lifecycle metadata preserved in staged dossier, got: %+v", staged[0])
	}

	// 8. Test UpsertStoryLifecycle
	lifecycle := &StoryLifecycleRecord{
		ClusterID:                "cluster_claude_37_release",
		AnchorArticleID:          "art_001",
		CanonicalHeadline:        dossier.CanonicalHeadline,
		Vertical:                 "ai",
		InitialGravity:           0.85,
		PeakHeatScore:            92.4,
		TotalArticlesAbsorbed:    1,
		TotalCommentsAbsorbed:    0,
		WeeklySynthesisEligible:  true,
		MonthlySynthesisEligible: false,
	}
	if err := store.UpsertStoryLifecycle(ctx, lifecycle); err != nil {
		t.Fatalf("UpsertStoryLifecycle failed: %v", err)
	}

	// Test peak heat update
	lifecycle.PeakHeatScore = 96.8
	lifecycle.TotalArticlesAbsorbed = 5
	if err := store.UpsertStoryLifecycle(ctx, lifecycle); err != nil {
		t.Fatalf("UpsertStoryLifecycle update failed: %v", err)
	}
	persisted := store.lifecycles["cluster_claude_37_release"]
	if persisted.PeakHeatScore != 96.8 {
		t.Errorf("Expected PeakHeatScore 96.8, got %f", persisted.PeakHeatScore)
	}
	if persisted.TotalArticlesAbsorbed != 5 {
		t.Errorf("Expected TotalArticlesAbsorbed 5, got %d", persisted.TotalArticlesAbsorbed)
	}
}
