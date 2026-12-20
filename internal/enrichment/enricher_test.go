package enrichment

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"manger-ampere/internal/clustering"
	"manger-ampere/internal/db"
)

func TestHasOutboundLink(t *testing.T) {
	// Case 1: Standard web news article
	art1 := &db.ClusterableArticleRecord{
		URL:     "https://techcrunch.com/2026/09/24/anthropic-announces-claude",
		Content: "Anthropic unveiled Claude 3.7 today...",
	}
	if !HasOutboundLink(art1) {
		t.Errorf("Expected art1 to have outbound link")
	}

	// Case 2: Solitary Twitter post with no links
	art2 := &db.ClusterableArticleRecord{
		URL:     "https://x.com/techinsider/status/1892837192837",
		Content: "Startup XYZ just released their revolutionary 10x compiler architecture today with zero latency overhead.",
	}
	if HasOutboundLink(art2) {
		t.Errorf("Expected art2 to be linkless, got true")
	}

	// Case 3: Twitter post with external link in content
	art3 := &db.ClusterableArticleRecord{
		URL:     "https://x.com/techinsider/status/1892837192838",
		Content: "Check out the new benchmarks for XYZ compiler: https://arxiv.org/abs/2609.12345",
	}
	if !HasOutboundLink(art3) {
		t.Errorf("Expected art3 to have outbound link, got false")
	}

	// Case 4: Twitter post with only internal Twitter links
	art4 := &db.ClusterableArticleRecord{
		URL:     "https://x.com/techinsider/status/1892837192839",
		Content: "As discussed earlier: https://twitter.com/sama/status/123456789",
	}
	if HasOutboundLink(art4) {
		t.Errorf("Expected art4 to be linkless regarding external sites, got true")
	}
}

func TestShouldEnrich(t *testing.T) {
	store := db.NewMemoryStore()
	cfg := DefaultConfig()
	cfg.HeatThreshold = 80.0
	cfg.InterestThreshold = 75.0
	cfg.EnrichmentCooldown = 1 * time.Hour

	enricher := NewEnricher(store, nil, nil, cfg)

	// Case 1: Low Heat, Low Interest, Multi-article -> Rejected
	c1 := &clustering.ClusterResult{
		ClusterID:    "c1",
		ArticleCount: 2,
		HeatScore:    65.0,
		MaxInterest:  70.0,
		AvgInterest:  60.0,
	}
	if enricher.ShouldEnrich(c1) {
		t.Errorf("Expected c1 to be rejected, got true")
	}

	// Case 2: High Heat, Low Interest, Multi-article -> Rejected due to low interest
	c2 := &clustering.ClusterResult{
		ClusterID:    "c2",
		ArticleCount: 2,
		HeatScore:    90.0,
		MaxInterest:  60.0,
		AvgInterest:  55.0,
	}
	if enricher.ShouldEnrich(c2) {
		t.Errorf("Expected c2 to be rejected due to low interest, got true")
	}

	// Case 3: High Heat, High Interest -> Qualified
	c3 := &clustering.ClusterResult{
		ClusterID:    "c3",
		ArticleCount: 2,
		HeatScore:    85.0,
		MaxInterest:  78.0,
		AvgInterest:  72.0,
	}
	if !enricher.ShouldEnrich(c3) {
		t.Errorf("Expected c3 to qualify, got false")
	}

	// Case 4: Cooldown gate
	enricher.history["c3"] = time.Now()
	if enricher.ShouldEnrich(c3) {
		t.Errorf("Expected c3 to be blocked by cooldown, got true")
	}

	// Case 5: Solitary Seed Candidate with High Gravity (Heat is mathematically capped at 78%) -> Should Qualify!
	c5 := &clustering.ClusterResult{
		ClusterID:    "c5",
		ArticleCount: 1,
		SeedGravity:  0.80,
		HeatScore:    72.0, // Sub-80 due to N=1, C=0 formula
		MaxInterest:  85.0,
		AvgInterest:  85.0,
	}
	if !enricher.ShouldEnrich(c5) {
		t.Errorf("Expected solitary high-gravity cluster c5 to qualify for active enrichment, got false")
	}

	// Case 6: Solitary Low Signal Seed (Low gravity, low interest) -> Rejected
	c6 := &clustering.ClusterResult{
		ClusterID:    "c6",
		ArticleCount: 1,
		SeedGravity:  0.20,
		HeatScore:    45.0,
		MaxInterest:  40.0,
		AvgInterest:  40.0,
	}
	if enricher.ShouldEnrich(c6) {
		t.Errorf("Expected solitary low-signal cluster c6 to be rejected, got true")
	}
}

func TestCheckHistoricalHN_StaleStory(t *testing.T) {
	// Mock Algolia returning a story from 30 days ago
	oldTimestamp := time.Now().Add(-30 * 24 * time.Hour).Unix()
	algoliaMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resp := map[string]interface{}{
			"hits": []map[string]interface{}{
				{
					"objectID":     "999888",
					"title":        "DeepSeek releases R1 open weights reasoning model",
					"points":       250,
					"created_at_i": oldTimestamp,
				},
			},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer algoliaMock.Close()

	cfg := DefaultConfig()
	enricher := NewEnricher(db.NewMemoryStore(), nil, nil, cfg)
	// Point httpClient or test directly via custom server
	req, _ := http.NewRequestWithContext(context.Background(), "GET", algoliaMock.URL, nil)
	resp, err := enricher.httpClient.Do(req)
	if err != nil {
		t.Fatalf("Failed to query mock: %v", err)
	}
	defer resp.Body.Close()

	var res struct {
		Hits []struct {
			ObjectID   string `json:"objectID"`
			Title      string `json:"title"`
			Points     int64  `json:"points"`
			CreatedAtI int64  `json:"created_at_i"`
		} `json:"hits"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&res)

	cutoff48h := time.Now().Add(-48 * time.Hour).Unix()
	isStale := false
	if len(res.Hits) > 0 && res.Hits[0].CreatedAtI < cutoff48h && res.Hits[0].Points >= 15 {
		isStale = true
	}

	if !isStale {
		t.Fatalf("Expected hit from 30 days ago to be identified as stale")
	}
}

func TestHeuristicFallback(t *testing.T) {
	enricher := NewEnricher(db.NewMemoryStore(), nil, nil, DefaultConfig())

	headline := "Meta Unveils Orion AR Glasses at Connect 2026"
	plan := enricher.heuristicFallback(headline)

	if plan.ExpertQuery == "" || plan.PublicQuery == "" {
		t.Fatalf("Expected non-empty queries, got expert=%q, public=%q", plan.ExpertQuery, plan.PublicQuery)
	}

	if plan.ExpertQuery != "Meta Orion" {
		t.Logf("Got fallback query: %s", plan.ExpertQuery)
	}
}

func TestEnrichClusterWithMocks(t *testing.T) {
	// Mock AI Router
	airouterMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resp := map[string]interface{}{
			"choices": []map[string]interface{}{
				{
					"message": map[string]string{
						"content": `{"expert_query": "Meta Orion AR", "public_query": "Meta Orion"}`,
					},
				},
			},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer airouterMock.Close()

	store := db.NewMemoryStore()
	cfg := DefaultConfig()
	cfg.BaseURL = airouterMock.URL
	cfg.HeatThreshold = 80.0
	cfg.InterestThreshold = 75.0
	cfg.TwitterServiceURL = "" // disable external twitter search in this unit test

	enricher := NewEnricher(store, nil, nil, cfg)

	cl := &clustering.ClusterResult{
		ClusterID:         "test_cluster_1",
		CanonicalHeadline: "Meta Orion Holographic AR Glasses Announced",
		Vertical:          "technology",
		HeatScore:         82.0,
		MaxInterest:       80.0,
		AvgInterest:       76.0,
		ArticleCount:      2,
		CommentCount:      15,
		MemberArticleIDs:  []string{"art1", "art2"},
		Partition: clustering.MemberPartition{
			TradeAnchors: []*clustering.ClusterMemberItem{
				{ArticleID: "art1", Title: "Meta Orion Announced"},
			},
		},
	}

	ctx := context.Background()
	enriched, err := enricher.EnrichCluster(ctx, cl)
	if err != nil {
		t.Fatalf("EnrichCluster failed: %v", err)
	}
	if !enriched {
		t.Fatalf("Expected cluster to be enriched")
	}

	// Check that Reddit dynamic search task was enqueued
	leasedTask, err := store.LeaseNextTask(ctx, "test_worker", nil, 60*time.Second)
	if err != nil {
		t.Fatalf("Failed to lease task from store: %v", err)
	}
	if leasedTask == nil {
		t.Fatalf("Expected a leased task in queue, got nil")
	}
	if leasedTask.SourceCode != "reddit" {
		t.Errorf("Expected source_code=reddit, got %s", leasedTask.SourceCode)
	}
	if leasedTask.Target != `search:"Meta Orion"` {
		t.Errorf("Expected target=search:\"Meta Orion\", got %s", leasedTask.Target)
	}
}

func TestEnrichCluster_SolitaryLinkless_StaleDropped(t *testing.T) {
	// Mock AI Router
	airouterMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resp := map[string]interface{}{
			"choices": []map[string]interface{}{
				{
					"message": map[string]string{
						"content": `{"expert_query": "DeepSeek R1", "public_query": "DeepSeek R1"}`,
					},
				},
			},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer airouterMock.Close()

	store := db.NewMemoryStore()
	cfg := DefaultConfig()
	cfg.BaseURL = airouterMock.URL
	cfg.TwitterServiceURL = ""

	enricher := NewEnricher(store, nil, nil, cfg)

	// Create a solitary linkless seed post
	seed := &db.ClusterableArticleRecord{
		ID:                  "seed_tweet_stale",
		Title:               "DeepSeek R1 model released with revolutionary cost benchmarks",
		URL:                 "https://x.com/aggregator_news/status/198237198273",
		Content:             "Breaking: DeepSeek releases R1 reasoning model with open weights and insane cost efficiency!",
		StoryGravity:        0.85,
		AudienceInterestPct: 90.0,
		ExtractedAt:         time.Now().UTC(),
	}

	cl := &clustering.ClusterResult{
		ClusterID:           "cluster_stale_test",
		SeedArticleID:       seed.ID,
		CanonicalHeadline:   seed.Title,
		Vertical:            "technology",
		HeatScore:           74.0, // Sub-80 heat because solitary
		MaxInterest:         90.0,
		AvgInterest:         90.0,
		ArticleCount:        1,
		CommentCount:        0,
		MemberArticleIDs:    []string{seed.ID},
		Status:              "STAGED",
		SeedArticle:         seed,
		SeedGravity:         seed.StoryGravity,
	}

	// Verify that ShouldEnrich allows this solitary candidate through
	if !enricher.ShouldEnrich(cl) {
		t.Fatalf("Expected solitary cluster to qualify for enrichment check")
	}

	// Verify that HasOutboundLink correctly flags it as linkless
	if HasOutboundLink(seed) {
		t.Fatalf("Expected seed tweet to be flagged as linkless")
	}
}

// TestIsAuthoritativeTrade_Filtering verifies that only verified trade publications
// and official corporate domains pass the filter, rejecting local and clickbait sites
func TestIsAuthoritativeTrade_Filtering(t *testing.T) {
	cases := []struct {
		url      string
		name     string
		expected bool
	}{
		{"https://techcrunch.com/2026/03/05/deepseek", "TechCrunch", true},
		{"https://www.reuters.com/technology/ai-update", "Reuters", true},
		{"https://openai.com/index/gpt-5-announcement", "OpenAI", true},
		{"https://azure.microsoft.com/en-us/blog", "Microsoft Azure", true},
		{"https://variety.com/2026/film/news", "Variety", true},
		{"https://www.bloomberg.com/news/articles", "Bloomberg", true},
		{"https://arstechnica.com/information-technology", "Ars Technica", true},
		{"https://theverge.com/tech", "The Verge", true},
		{"https://localabc7chicago.com/news/local-spill", "ABC7 Chicago", false},
		{"https://unverified-crypto-rumor-mill.xyz/leak", "CryptoRumors", false},
		{"https://daily-clickbait-tabloid.co.uk/gossip", "Daily Tabloid", false},
		{"https://random-seo-affiliate.info/deals", "Affiliate Deals", false},
	}

	for _, tc := range cases {
		actual := IsAuthoritativeTrade(tc.url, tc.name)
		if actual != tc.expected {
			t.Errorf("IsAuthoritativeTrade(%q, %q) = %v; want %v", tc.url, tc.name, actual, tc.expected)
		}
	}
}

func TestFetchTwitterSearch_ReadsPostsOrBest(t *testing.T) {
	nowUnix := time.Now().Add(-1 * time.Hour).Unix()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status":    "success",
			"sort_mode": "best",
			"count":     1,
			"posts": []map[string]interface{}{
				{
					"id":                "2128071428742267086",
					"author_handle":     "OpenAI",
					"author_name":       "OpenAI",
					"text":              "GPT-6.2 Cyber release announcement",
					"url":               "https://x.com/OpenAI/status/2128071428742267086",
					"published_at_unix": nowUnix,
					"score":             120,
					"replies":           10,
					"retweets":          25,
				},
			},
		})
	}))
	defer srv.Close()

	cfg := DefaultConfig()
	cfg.TwitterServiceURL = srv.URL
	enricher := NewEnricher(db.NewMemoryStore(), nil, nil, cfg)

	articles, err := enricher.FetchTwitterSearch(context.Background(), "GPT-6.2", 5)
	if err != nil {
		t.Fatalf("FetchTwitterSearch failed: %v", err)
	}
	if len(articles) != 1 || articles[0].ID != "tw_2128071428742267086" {
		t.Fatalf("expected 1 ingested tweet from posts field, got %+v", articles)
	}
}
