package enrichment

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"manger-ampere/internal/airouter"
	"manger-ampere/internal/clustering"
	"manger-ampere/internal/db"
	"manger-ampere/internal/monitor"
)

var urlExtractRegex = regexp.MustCompile(`https?://[^\s<>"'()]+`)

// Config defines the parameters for AI-guided active search enrichment
type Config struct {
	BaseURL            string        // AIRouter base URL
	Token              string        // AIRouter bearer token
	Model              string        // Primary query extraction model (gemini-4-hydrogen-medium)
	FallbackModel      string        // Fallback model (gemini-4-hydrogen-low)
	HeatThreshold      float64       // Min cultural heat to qualify (default: 80.0)
	InterestThreshold  float64       // Min audience interest to qualify (default: 75.0)
	EnrichmentCooldown time.Duration // Cooldown before re-enriching a cluster (default: 4h)
	TwitterServiceURL  string        // Dedicated Twitter-service endpoint for live search (default: http://localhost:8082)
}

// DefaultConfig returns calibrated defaults
func DefaultConfig() Config {
	return Config{
		BaseURL:            "",
		Model:              "gemini-4-hydrogen-medium",
		FallbackModel:      "gemini-4-hydrogen-low",
		HeatThreshold:      80.0,
		InterestThreshold:  75.0,
		EnrichmentCooldown: 4 * time.Hour,
		TwitterServiceURL:  "http://localhost:8082",
	}
}

// QueryPlan represents the dual entity queries for deep discovery
type QueryPlan struct {
	ExpertQuery string `json:"expert_query"`
	PublicQuery string `json:"public_query"`
}

// Enricher coordinates AI query extraction, Algolia REST, and Reddit worker task dispatch
type Enricher struct {
	store      db.Store
	mon        *monitor.Client
	logger     *slog.Logger
	cfg        Config
	httpClient *http.Client
	mu         sync.RWMutex
	history    map[string]time.Time
}

// NewEnricher instantiates an active search enricher
func NewEnricher(store db.Store, mon *monitor.Client, logger *slog.Logger, cfg Config) *Enricher {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.Model == "" {
		cfg.Model = "gemini-4-hydrogen-medium"
	}
	if cfg.FallbackModel == "" {
		cfg.FallbackModel = "gemini-4-hydrogen-low"
	}
	if cfg.HeatThreshold <= 0 {
		cfg.HeatThreshold = 80.0
	}
	if cfg.InterestThreshold <= 0 {
		cfg.InterestThreshold = 75.0
	}
	if cfg.EnrichmentCooldown <= 0 {
		cfg.EnrichmentCooldown = 4 * time.Hour
	}

	return &Enricher{
		store:  store,
		mon:    mon,
		logger: logger,
		cfg:    cfg,
		httpClient: &http.Client{
			Timeout: 15 * time.Second,
		},
		history: make(map[string]time.Time),
	}
}

// HasOutboundLink checks whether an article points to or contains an external destination URL
// (i.e. not self-referential to social platform host domains)
func HasOutboundLink(art *db.ClusterableArticleRecord) bool {
	if art == nil {
		return false
	}

	lowerURL := strings.ToLower(strings.TrimSpace(art.URL))
	isSocialPlatform := strings.Contains(lowerURL, "x.com/") ||
		strings.Contains(lowerURL, "twitter.com/") ||
		strings.Contains(lowerURL, "reddit.com/") ||
		strings.Contains(lowerURL, "bsky.app/")

	// If primary URL is already a non-social news/trade/blog website, it is an outbound destination
	if !isSocialPlatform && (strings.HasPrefix(lowerURL, "http://") || strings.HasPrefix(lowerURL, "https://")) {
		return true
	}

	// For social posts, scan the content text for external destination links
	urls := urlExtractRegex.FindAllString(art.Content, -1)
	for _, u := range urls {
		lu := strings.ToLower(u)
		if !strings.Contains(lu, "x.com/") &&
			!strings.Contains(lu, "twitter.com/") &&
			!strings.Contains(lu, "reddit.com/") &&
			!strings.Contains(lu, "bsky.app/") {
			return true
		}
	}

	return false
}

// ShouldEnrich evaluates whether a candidate cluster qualifies for active enrichment
func (e *Enricher) ShouldEnrich(cl *clustering.ClusterResult) bool {
	if cl == nil {
		return false
	}

	// 1. Cooldown check to prevent repeated query churn
	e.mu.RLock()
	lastEnriched, exists := e.history[cl.ClusterID]
	e.mu.RUnlock()

	if exists && time.Since(lastEnriched) < e.cfg.EnrichmentCooldown {
		return false
	}

	// 2. Dual Qualification Gate: Heat >= 80.0% AND (MaxInterest >= 75.0% || AvgInterest >= 75.0%)
	if cl.HeatScore >= e.cfg.HeatThreshold && (cl.MaxInterest >= e.cfg.InterestThreshold || cl.AvgInterest >= e.cfg.InterestThreshold) {
		return true
	}

	// 3. Solitary High-Signal Gate: ArticleCount == 1 and (Gravity >= 0.50 or MaxInterest >= 75%)
	// Because solitary posts mathematically cap at ~78% heat before community friction,
	// active search verification is essential to verify if the news is fresh, stale, or corroborated.
	if cl.ArticleCount == 1 && (cl.SeedGravity >= 0.50 || cl.MaxInterest >= e.cfg.InterestThreshold) {
		return true
	}

	return false
}

// GenerateQueries uses Gemini to extract 2-3 word entity terms tailored for expert and public search
func (e *Enricher) GenerateQueries(ctx context.Context, headline, vertical string) (*QueryPlan, error) {
	plan, _, err := airouter.ExecuteWithFallback(
		ctx,
		e.httpClient,
		e.cfg.BaseURL,
		e.cfg.Token,
		e.cfg.Model,
		e.cfg.FallbackModel,
		func(model string) (*QueryPlan, error) {
			res, callErr := e.callAIRouter(ctx, model, headline, vertical)
			if callErr != nil {
				return nil, callErr
			}
			if res == nil || res.ExpertQuery == "" || res.PublicQuery == "" {
				return nil, fmt.Errorf("empty query plan from model %s", model)
			}
			return res, nil
		},
	)
	if err == nil && plan != nil {
		return plan, nil
	}

	e.logger.Warn("All query models failed, falling back to heuristic extraction", "primary", e.cfg.Model, "fallback", e.cfg.FallbackModel, "error", err)
	// Deterministic algorithmic fallback if LLM is unavailable
	return e.heuristicFallback(headline), nil
}

func (e *Enricher) callAIRouter(ctx context.Context, model, headline, vertical string) (*QueryPlan, error) {
	prompt := fmt.Sprintf(`You are a concise search query generator for technical intelligence.
Extract TWO search queries from this news headline:
1. expert_query: 2-3 words identifying the technical entity, architecture, or benchmark (e.g. for Hacker News engineering discussions).
2. public_query: 2-3 words identifying the consumer product, company, or event (e.g. for Reddit community discussions).

Rules:
- Keep each query strictly to 2 to 3 words.
- Do NOT use boolean operators, quotes, or punctuation.
- Output ONLY valid JSON: {"expert_query": "...", "public_query": "..."}

Headline: %s
Vertical: %s`, headline, vertical)

	reqBody := map[string]interface{}{
		"model": model,
		"messages": []map[string]string{
			{"role": "user", "content": prompt},
		},
		"temperature": 0.1,
	}

	jsonBytes, err := json.Marshal(reqBody)
	if err != nil {
		return nil, err
	}

	endpoint := fmt.Sprintf("%s/v1/chat/completions", strings.TrimRight(e.cfg.BaseURL, "/"))
	req, err := http.NewRequestWithContext(ctx, "POST", endpoint, bytes.NewReader(jsonBytes))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if e.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+e.cfg.Token)
	}

	resp, err := e.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("airouter returned status %d: %s", resp.StatusCode, string(body))
	}

	var chatResp struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&chatResp); err != nil {
		return nil, err
	}
	if len(chatResp.Choices) == 0 {
		return nil, fmt.Errorf("empty choices from airouter")
	}

	rawContent := strings.TrimSpace(chatResp.Choices[0].Message.Content)
	// Strip markdown code fences if returned
	rawContent = strings.TrimPrefix(rawContent, "```json")
	rawContent = strings.TrimPrefix(rawContent, "```")
	rawContent = strings.TrimSuffix(rawContent, "```")
	rawContent = strings.TrimSpace(rawContent)

	var plan QueryPlan
	if err := json.Unmarshal([]byte(rawContent), &plan); err != nil {
		return nil, fmt.Errorf("failed to parse query plan json: %w (raw: %s)", err, rawContent)
	}

	plan.ExpertQuery = cleanQuery(plan.ExpertQuery)
	plan.PublicQuery = cleanQuery(plan.PublicQuery)
	return &plan, nil
}

func (e *Enricher) heuristicFallback(headline string) *QueryPlan {
	stopWords := map[string]bool{
		"a": true, "an": true, "the": true, "and": true, "or": true, "in": true, "on": true,
		"at": true, "to": true, "for": true, "with": true, "by": true, "from": true,
		"is": true, "are": true, "was": true, "were": true, "of": true, "how": true,
		"why": true, "what": true, "new": true, "launches": true, "announces": true,
		"releases": true, "reveals": true, "shows": true, "unveils": true,
	}

	words := strings.Fields(regexp.MustCompile(`[^a-zA-Z0-9\s]`).ReplaceAllString(headline, " "))
	var meaningful []string
	for _, w := range words {
		lw := strings.ToLower(w)
		if len(lw) > 1 && !stopWords[lw] {
			meaningful = append(meaningful, w)
		}
	}

	var q string
	if len(meaningful) >= 2 {
		q = strings.Join(meaningful[:2], " ")
	} else if len(meaningful) == 1 {
		q = meaningful[0]
	} else {
		q = "Tech News"
	}

	return &QueryPlan{
		ExpertQuery: q,
		PublicQuery: q,
	}
}

func cleanQuery(q string) string {
	q = strings.ReplaceAll(q, `"`, "")
	q = strings.ReplaceAll(q, `'`, "")
	words := strings.Fields(q)
	if len(words) > 3 {
		words = words[:3]
	}
	return strings.Join(words, " ")
}

// CheckHistoricalHN checks whether a story topic/entity already has historical coverage (>48h ago) on Hacker News.
// This prevents recycled claims or old announcements without outbound links from masquerading as breaking news.
func (e *Enricher) CheckHistoricalHN(ctx context.Context, query string, headlineEntities []string) (isStale bool, earliestAge time.Duration, hitTitle string, err error) {
	if query == "" {
		return false, 0, "", nil
	}

	encoded := url.QueryEscape(query)
	// Query Algolia by relevance across all time
	storyURL := fmt.Sprintf("https://hn.algolia.com/api/v1/search?query=%s&tags=story&hitsPerPage=5", encoded)

	req, err := http.NewRequestWithContext(ctx, "GET", storyURL, nil)
	if err != nil {
		return false, 0, "", err
	}
	req.Header.Set("User-Agent", "Evinous-Active-Enricher/1.0")

	resp, err := e.httpClient.Do(req)
	if err != nil {
		return false, 0, "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return false, 0, "", fmt.Errorf("algolia historical search returned status %d", resp.StatusCode)
	}

	var res struct {
		Hits []struct {
			ObjectID   string `json:"objectID"`
			Title      string `json:"title"`
			Points     int64  `json:"points"`
			CreatedAtI int64  `json:"created_at_i"`
		} `json:"hits"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return false, 0, "", err
	}

	cutoff48h := time.Now().Add(-48 * time.Hour).Unix()

	for _, hit := range res.Hits {
		if hit.ObjectID == "" || hit.Title == "" || hit.CreatedAtI == 0 {
			continue
		}
		// If story was created older than 48 hours ago
		if hit.CreatedAtI < cutoff48h {
			hitEntities := clustering.ExtractNamedEntities(hit.Title)
			overlap := clustering.EntityOverlapCount(headlineEntities, hitEntities)
			// High-confidence match: substantial points and overlapping named entities
			if hit.Points >= 15 && (overlap >= 2 || (len(headlineEntities) == 1 && overlap >= 1)) {
				age := time.Since(time.Unix(hit.CreatedAtI, 0))
				return true, age, hit.Title, nil
			}
		}
	}

	return false, 0, "", nil
}

// FetchTwitterSearch queries twitter-service's /api/search endpoint for live community posts
func (e *Enricher) FetchTwitterSearch(ctx context.Context, query string, limit int) ([]*db.ArticleRecord, error) {
	if e.cfg.TwitterServiceURL == "" || query == "" {
		return nil, nil
	}
	if limit <= 0 {
		limit = 5
	}

	endpoint := fmt.Sprintf("%s/api/search?q=%s&hours=48&limit=%d&sort=best",
		strings.TrimRight(e.cfg.TwitterServiceURL, "/"),
		url.QueryEscape(query),
		limit,
	)

	req, err := http.NewRequestWithContext(ctx, "GET", endpoint, nil)
	if err != nil {
		return nil, err
	}

	resp, err := e.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("twitter-service returned status %d", resp.StatusCode)
	}

	type twitterSearchTweet struct {
		ID              string `json:"id"`
		AuthorHandle    string `json:"author_handle"`
		AuthorName      string `json:"author_name"`
		Text            string `json:"text"`
		URL             string `json:"url"`
		PublishedAtUnix int64  `json:"published_at_unix"`
		Score           int64  `json:"score"`
		Replies         int64  `json:"replies"`
		Retweets        int64  `json:"retweets"`
	}

	var searchResp struct {
		Status string               `json:"status"`
		Count  int                  `json:"count"`
		Best   []twitterSearchTweet `json:"best"`
		Posts  []twitterSearchTweet `json:"posts"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&searchResp); err != nil {
		return nil, err
	}

	tweets := searchResp.Best
	if len(tweets) == 0 {
		tweets = searchResp.Posts
	}

	var articles []*db.ArticleRecord
	for _, t := range tweets {
		if t.ID == "" || t.Text == "" {
			continue
		}
		pubTime := time.Unix(t.PublishedAtUnix, 0).UTC()
		articles = append(articles, &db.ArticleRecord{
			ID:            "tw_" + t.ID,
			SourceCode:    "twitter_x",
			Vertical:      "technology",
			Title:         fmt.Sprintf("@%s on X: %s", t.AuthorHandle, truncate(t.Text, 80)),
			URL:           t.URL,
			Author:        t.AuthorHandle,
			PublishedAt:   &pubTime,
			Summary:       t.Text,
			Content:       t.Text,
			Score:         t.Score,
			CommentsCount: t.Replies,
			RetweetsCount: t.Retweets,
			Metadata: map[string]string{
				"signal_role":        "public_practitioner_reaction",
				"detected_archetype": "community_reaction",
				"twitter_post_id":    t.ID,
			},
			ExtractedAt: time.Now().UTC(),
		})
	}

	return articles, nil
}

func truncate(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}


// AuthoritativeTradeDomains is a curated whitelist of verified trade press, tier-1 news wires, and primary domains
var AuthoritativeTradeDomains = map[string]bool{
	// Global Tier-1 Financial & Wire Services
	"reuters.com":        true,
	"bloomberg.com":      true,
	"wsj.com":            true,
	"ft.com":               true,
	"cnbc.com":             true,
	"apnews.com":           true,
	"nytimes.com":          true,
	"washingtonpost.com":   true,
	"bbc.com":              true,
	"bbc.co.uk":            true,
	"theguardian.com":      true,

	// Technology, AI & Deep Tech Press
	"techcrunch.com":    true,
	"theverge.com":      true,
	"arstechnica.com":   true,
	"wired.com":         true,
	"venturebeat.com":   true,
	"theinformation.com": true,
	"semafor.com":       true,
	"zdnet.com":         true,
	"engadget.com":      true,
	"siliconangle.com":  true,
	"thenewstack.io":    true,
	"404media.co":       true,
	"tomshardware.com":  true,
	"anandtech.com":     true,
	"theregister.com":   true,
	"spectrum.ieee.org": true,
	"cnet.com":          true,
	"mashable.com":      true,
	"axios.com":         true,
	"nature.com":        true,
	"science.org":       true,

	// Entertainment & Media Trade Press
	"variety.com":           true,
	"hollywoodreporter.com": true,
	"deadline.com":          true,
	"indiewire.com":         true,
	"ign.com":               true,
	"polygon.com":           true,
	"eurogamer.net":         true,
	"kotaku.com":            true,
	"billboard.com":         true,
	"rollingstone.com":      true,
	"screenrant.com":        true,
	"gamespot.com":          true,

	// Official Primary Corporate & Developer Channels
	"openai.com":        true,
	"anthropic.com":     true,
	"microsoft.com":     true,
	"google.com":        true,
	"apple.com":         true,
	"meta.com":          true,
	"amazon.com":        true,
	"nvidia.com":        true,
	"github.com":        true,
	"github.blog":       true,
	"huggingface.co":    true,
	"oracle.com":        true,
	"aws.amazon.com":    true,
	"netflix.com":       true,
	"disney.com":        true,
	"sony.com":          true,
	"nintendo.com":      true,
	"rockstargames.com": true,

	// Official PR Newswires
	"prnewswire.com":    true,
	"businesswire.com":  true,
	"globenewswire.com": true,
}

// IsAuthoritativeTrade verifies whether a news source URL or name belongs to an authoritative trade publication
func IsAuthoritativeTrade(sourceURL, sourceName string) bool {
	if sourceURL != "" {
		u, err := url.Parse(sourceURL)
		if err == nil {
			host := strings.ToLower(strings.TrimPrefix(u.Hostname(), "www."))
			if AuthoritativeTradeDomains[host] {
				return true
			}
			for domain := range AuthoritativeTradeDomains {
				if strings.HasSuffix(host, "."+domain) {
					return true
				}
			}
		}
	}
	nameLower := strings.ToLower(strings.TrimSpace(sourceName))
	for domain := range AuthoritativeTradeDomains {
		base := strings.Split(domain, ".")[0]
		if len(base) > 3 && (nameLower == base || strings.HasPrefix(nameLower, base+" ")) {
			return true
		}
	}
	return false
}

func cleanGoogleNewsTitle(title string) string {
	idx := strings.LastIndex(title, " - ")
	if idx > 0 {
		return strings.TrimSpace(title[:idx])
	}
	return strings.TrimSpace(title)
}

type googleNewsRSS struct {
	XMLName xml.Name `xml:"rss"`
	Channel struct {
		Items []struct {
			Title       string `xml:"title"`
			Link        string `xml:"link"`
			PubDate     string `xml:"pubDate"`
			Description string `xml:"description"`
			Source      struct {
				URL  string `xml:"url,attr"`
				Name string `xml:",chardata"`
			} `xml:"source"`
		} `xml:"item"`
	} `xml:"channel"`
}

// FetchGoogleNewsTradeAnchors queries Google News RSS and filters strictly for authoritative trade outlets
func (e *Enricher) FetchGoogleNewsTradeAnchors(ctx context.Context, query string, limit int) ([]*db.ArticleRecord, error) {
	if query == "" {
		return nil, nil
	}
	if limit <= 0 {
		limit = 3
	}

	searchURL := fmt.Sprintf("https://news.google.com/rss/search?q=%s&hl=en-US&gl=US&ceid=US:en", url.QueryEscape(query))
	req, err := http.NewRequestWithContext(ctx, "GET", searchURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "MangerAmpere/1.0 (NewsCorroboration; contact@evinous.ai)")

	resp, err := e.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("google news rss returned status %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var rss googleNewsRSS
	if err := xml.Unmarshal(body, &rss); err != nil {
		return nil, fmt.Errorf("failed to parse google news rss xml: %w", err)
	}

	var articles []*db.ArticleRecord
	for _, item := range rss.Channel.Items {
		if len(articles) >= limit {
			break
		}

		if !IsAuthoritativeTrade(item.Source.URL, item.Source.Name) {
			continue
		}

		cleanTitle := cleanGoogleNewsTitle(item.Title)
		pubTime := time.Now().UTC()
		if item.PubDate != "" {
			if t, err := time.Parse(time.RFC1123, item.PubDate); err == nil {
				pubTime = t.UTC()
			} else if t, err := time.Parse(time.RFC1123Z, item.PubDate); err == nil {
				pubTime = t.UTC()
			}
		}

		h := sha256.New()
		h.Write([]byte(item.Link))
		artID := fmt.Sprintf("gnews_%s", hex.EncodeToString(h.Sum(nil))[:16])

		author := item.Source.Name
		if author == "" {
			author = "Verified Trade Press"
		}

		articles = append(articles, &db.ArticleRecord{
			ID:            artID,
			SourceCode:    "gnews_trade",
			Vertical:      "technology",
			Title:         cleanTitle,
			URL:           item.Link,
			Author:        author,
			PublishedAt:   &pubTime,
			Summary:       cleanHTML(item.Description),
			Content:       cleanHTML(item.Description),
			Score:         100, // Authoritative trade signal
			CommentsCount: 0,
			RetweetsCount: 0,
			Metadata: map[string]string{
				"signal_role":        "ground_truth_news",
				"detected_archetype": "verified_trade_coverage",
				"source_name":        item.Source.Name,
				"source_url":         item.Source.URL,
				"tier":               "X1",
			},
			ExtractedAt: time.Now().UTC(),
		})
	}

	return articles, nil
}

// FetchHackerNews performs zero-overhead Algolia REST search for technical insider threads and comments
func (e *Enricher) FetchHackerNews(ctx context.Context, query string, maxHits int) ([]*db.ArticleRecord, []*db.CommentRecord, error) {
	if maxHits <= 0 {
		maxHits = 3
	}

	cutoff48h := time.Now().Add(-48 * time.Hour).Unix()
	encoded := url.QueryEscape(query)
	storyURL := fmt.Sprintf("https://hn.algolia.com/api/v1/search_by_date?query=%s&tags=story&numericFilters=%s&hitsPerPage=%d", encoded, url.QueryEscape(fmt.Sprintf("created_at_i>=%d", cutoff48h)), maxHits)

	req, err := http.NewRequestWithContext(ctx, "GET", storyURL, nil)
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("User-Agent", "Evinous-Active-Enricher/1.0")

	resp, err := e.httpClient.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, nil, fmt.Errorf("algolia returned status %d", resp.StatusCode)
	}

	var res struct {
		Hits []struct {
			ObjectID    string   `json:"objectID"`
			Title       string   `json:"title"`
			URL         string   `json:"url"`
			Author      string   `json:"author"`
			Points      int64    `json:"points"`
			NumComments int64    `json:"num_comments"`
			StoryText   string   `json:"story_text"`
			CreatedAtI  int64    `json:"created_at_i"`
			Tags        []string `json:"_tags"`
		} `json:"hits"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, nil, err
	}

	var articles []*db.ArticleRecord
	var comments []*db.CommentRecord

	for _, hit := range res.Hits {
		if hit.ObjectID == "" || hit.Title == "" {
			continue
		}
		if hit.CreatedAtI > 0 && hit.CreatedAtI < cutoff48h {
			continue
		}

		articleLink := hit.URL
		if articleLink == "" {
			articleLink = fmt.Sprintf("https://news.ycombinator.com/item?id=%s", hit.ObjectID)
		}

		pubTime := time.Unix(hit.CreatedAtI, 0).UTC()
		if hit.CreatedAtI == 0 {
			pubTime = time.Now().UTC()
		}

		canonicalID := "hn_" + hit.ObjectID
		articles = append(articles, &db.ArticleRecord{
			ID:            canonicalID,
			SourceCode:    "hacker_news",
			Vertical:      "technology",
			Title:         hit.Title,
			URL:           articleLink,
			Author:        hit.Author,
			PublishedAt:   &pubTime,
			Summary:       hit.Title,
			Content:       hit.StoryText,
			Score:         hit.Points,
			CommentsCount: hit.NumComments,
			Metadata: map[string]string{
				"signal_role":        "expert_insider_analysis",
				"detected_archetype": "technical_breakdown",
				"hn_object_id":       hit.ObjectID,
			},
			ExtractedAt: time.Now().UTC(),
		})

		// If story has comments, fetch top comments
		if hit.NumComments > 0 {
			storyComments, _ := e.fetchHNComments(ctx, hit.ObjectID, 5)
			comments = append(comments, storyComments...)
		}
	}

	return articles, comments, nil
}

func (e *Enricher) fetchHNComments(ctx context.Context, storyID string, limit int) ([]*db.CommentRecord, error) {
	commentURL := fmt.Sprintf("https://hn.algolia.com/api/v1/search?tags=comment,story_%s&hitsPerPage=%d", storyID, limit)
	req, err := http.NewRequestWithContext(ctx, "GET", commentURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "Evinous-Active-Enricher/1.0")

	resp, err := e.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("algolia comments returned status %d", resp.StatusCode)
	}

	var res struct {
		Hits []struct {
			ObjectID    string `json:"objectID"`
			Author      string `json:"author"`
			CommentText string `json:"comment_text"`
			Points      int64  `json:"points"`
			CreatedAtI  int64  `json:"created_at_i"`
		} `json:"hits"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, err
	}

	var records []*db.CommentRecord
	for _, hit := range res.Hits {
		clean := cleanHTML(hit.CommentText)
		if len(clean) < 15 {
			continue
		}
		pubTime := time.Unix(hit.CreatedAtI, 0).UTC()
		records = append(records, &db.CommentRecord{
			ID:          "hnc_" + hit.ObjectID,
			ArticleID:   "hn_" + storyID,
			Author:      hit.Author,
			Body:        clean,
			Score:       hit.Points,
			PublishedAt: &pubTime,
			ExtractedAt: time.Now().UTC(),
		})
	}
	return records, nil
}

func cleanHTML(s string) string {
	re := regexp.MustCompile(`<[^>]*>`)
	cleaned := re.ReplaceAllString(s, " ")
	return strings.TrimSpace(strings.ReplaceAll(cleaned, "&#x27;", "'"))
}

// EnrichCluster executes the end-to-end active search enrichment on a qualified candidate cluster
func (e *Enricher) EnrichCluster(ctx context.Context, cl *clustering.ClusterResult) (bool, error) {
	if !e.ShouldEnrich(cl) {
		return false, nil
	}

	e.logger.Info("🚀 Initiating Active Search Enrichment for qualified cluster",
		"cluster_id", cl.ClusterID,
		"seed_headline", cl.CanonicalHeadline,
		"heat_score", cl.HeatScore,
		"max_interest", cl.MaxInterest,
		"article_count", cl.ArticleCount,
	)

	// 1. Generate precision 2-3 word entity queries via Gemini 4 Hydrogen
	plan, err := e.GenerateQueries(ctx, cl.CanonicalHeadline, cl.Vertical)
	if err != nil {
		e.logger.Error("Failed to generate queries for cluster", "cluster_id", cl.ClusterID, "error", err)
		return false, err
	}

	e.logger.Info("🔍 Query Plan synthesized by Gemini",
		"cluster_id", cl.ClusterID,
		"expert_query", plan.ExpertQuery,
		"public_query", plan.PublicQuery,
	)

	// 2. Solitary Linkless Story Age & Coverage Verification
	// If this post has no outbound link and is solitary, verify that the news is not stale/recycled
	isLinkless := cl.ArticleCount == 1 && !HasOutboundLink(cl.SeedArticle)
	if isLinkless {
		seedEntities := clustering.ExtractNamedEntities(cl.CanonicalHeadline)
		isStale, earliestAge, matchedTitle, err := e.CheckHistoricalHN(ctx, plan.ExpertQuery, seedEntities)
		if err == nil && isStale {
			e.logger.Warn("⚠️ Solitary linkless story verified as STALE / RECYCLED from historical coverage. Dropping cluster.",
				"cluster_id", cl.ClusterID,
				"seed_headline", cl.CanonicalHeadline,
				"matched_historical_story", matchedTitle,
				"age_hours", earliestAge.Hours(),
			)
			cl.Status = "STALE_DROPPED"
			if e.mon != nil {
				e.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Cluster %s ('%s') dropped as STALE_DROPPED (earliest coverage: %.1fh ago: '%s')",
					cl.ClusterID, cl.CanonicalHeadline, earliestAge.Hours(), matchedTitle))
			}
			return false, nil
		}
	}

	// 2b. Trade Anchor Corroboration:
	// If cluster currently lacks any Trade Anchors, actively query Google News RSS
	// to discover and corroborate with verified trade press / official corporate announcements.
	if len(cl.Partition.TradeAnchors) == 0 {
		e.logger.Info("🔍 Cluster lacks Trade Anchor; querying Google News RSS for verified trade press",
			"cluster_id", cl.ClusterID,
			"query", plan.ExpertQuery,
		)
		tradeArticles, tradeErr := e.FetchGoogleNewsTradeAnchors(ctx, plan.ExpertQuery, 2)
		if tradeErr != nil {
			e.logger.Warn("Google News RSS trade search failed", "query", plan.ExpertQuery, "error", tradeErr)
		} else if len(tradeArticles) > 0 {
			_, _, _ = e.store.UpsertArticles(ctx, tradeArticles)
			existingMemberMap := make(map[string]bool)
			for _, mid := range cl.MemberArticleIDs {
				existingMemberMap[mid] = true
			}
			for _, art := range tradeArticles {
				if !existingMemberMap[art.ID] {
					cl.MemberArticleIDs = append(cl.MemberArticleIDs, art.ID)
					existingMemberMap[art.ID] = true

					cl.Partition.TradeAnchors = append(cl.Partition.TradeAnchors, &clustering.ClusterMemberItem{
						ArticleID:           art.ID,
						SourceCode:          art.SourceCode,
						URL:                 art.URL,
						Title:               art.Title,
						Author:              art.Author,
						Score:               art.Score,
						CommentsCount:       art.CommentsCount,
						ExtractedAt:         art.ExtractedAt,
						SignalRole:          "ground_truth_news",
						DetectedArchetype:   "verified_trade_coverage",
						AudienceInterestPct: cl.MaxInterest,
						StoryGravity:        0.85,
						CosineSimilarity:    0.85,
					})
				}
			}
			e.logger.Info("✅ Successfully corroborated cluster with verified trade anchors",
				"cluster_id", cl.ClusterID,
				"trade_anchors_added", len(tradeArticles),
			)
			if e.mon != nil {
				e.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Cluster %s ('%s') corroborated with %d trade anchors via Google News RSS",
					cl.ClusterID, cl.CanonicalHeadline, len(tradeArticles)))
			}
		}
	}

	// 3. Immediate zero-latency Hacker News Algolia REST Query (within 48h active window)
	hnArticles, hnComments, err := e.FetchHackerNews(ctx, plan.ExpertQuery, 3)
	if err != nil {
		e.logger.Warn("Hacker News Algolia search failed", "query", plan.ExpertQuery, "error", err)
	}

	var addedHNCount int
	if len(hnArticles) > 0 {
		_, _, _ = e.store.UpsertArticles(ctx, hnArticles)
		if len(hnComments) > 0 {
			_ = e.store.InsertComments(ctx, hnComments)
		}

		existingMemberMap := make(map[string]bool)
		for _, mid := range cl.MemberArticleIDs {
			existingMemberMap[mid] = true
		}

		for _, art := range hnArticles {
			if !existingMemberMap[art.ID] {
				cl.MemberArticleIDs = append(cl.MemberArticleIDs, art.ID)
				existingMemberMap[art.ID] = true
				addedHNCount++

				// Add to ExpertInsiders perspective partition
				cl.Partition.ExpertInsiders = append(cl.Partition.ExpertInsiders, &clustering.ClusterMemberItem{
					ArticleID:           art.ID,
					SourceCode:          art.SourceCode,
					URL:                 art.URL,
					Title:               art.Title,
					Author:              art.Author,
					Score:               art.Score,
					CommentsCount:       art.CommentsCount,
					ExtractedAt:         art.ExtractedAt,
					SignalRole:          "expert_insider_analysis",
					DetectedArchetype:   "technical_breakdown",
					AudienceInterestPct: cl.MaxInterest,
					StoryGravity:        0.75,
					CosineSimilarity:    0.85,
				})
			}
		}

		// Hydrate comments into the cluster for context compression & synthesis
		for _, c := range hnComments {
			cl.HydratedComments = append(cl.HydratedComments, fmt.Sprintf("@%s: %s", c.Author, c.Body))
		}
	}

	// 4. Live Twitter/X Community Search (if twitter-service is reachable)
	var addedTwitterCount int
	if e.cfg.TwitterServiceURL != "" {
		twArticles, twErr := e.FetchTwitterSearch(ctx, plan.PublicQuery, 3)
		if twErr != nil {
			e.logger.Debug("Twitter search skipped or unavailable", "error", twErr)
		} else if len(twArticles) > 0 {
			_, _, _ = e.store.UpsertArticles(ctx, twArticles)
			existingMemberMap := make(map[string]bool)
			for _, mid := range cl.MemberArticleIDs {
				existingMemberMap[mid] = true
			}
			for _, art := range twArticles {
				if !existingMemberMap[art.ID] {
					cl.MemberArticleIDs = append(cl.MemberArticleIDs, art.ID)
					existingMemberMap[art.ID] = true
					addedTwitterCount++

					cl.Partition.PublicReactions = append(cl.Partition.PublicReactions, &clustering.ClusterMemberItem{
						ArticleID:           art.ID,
						SourceCode:          art.SourceCode,
						URL:                 art.URL,
						Title:               art.Title,
						Author:              art.Author,
						Score:               art.Score,
						CommentsCount:       art.CommentsCount,
						ExtractedAt:         art.ExtractedAt,
						SignalRole:          "public_practitioner_reaction",
						DetectedArchetype:   "community_reaction",
						AudienceInterestPct: cl.MaxInterest,
						StoryGravity:        0.60,
						CosineSimilarity:    0.80,
					})
					cl.HydratedComments = append(cl.HydratedComments, fmt.Sprintf("@%s on X: %s", art.Author, art.Content))
				}
			}
		}
	}

	// Recalculate cultural heat with enriched volume
	cl.ArticleCount = len(cl.MemberArticleIDs)
	cl.CommentCount += len(hnComments)
	cl.HeatScore = clustering.ComputeCulturalHeat(cl.MaxInterest, cl.AvgInterest, cl.ArticleCount, cl.CommentCount)

	// 5. Enqueue Reddit Dynamic Search for scraper-micro workers
	redditTarget := fmt.Sprintf("search:\"%s\"", plan.PublicQuery)
	enqueueErr := e.store.EnqueueDynamicTask(ctx, "reddit", cl.Vertical, redditTarget, 10, 8, 1500)
	if enqueueErr != nil {
		e.logger.Warn("Failed to enqueue Reddit dynamic search task", "target", redditTarget, "error", enqueueErr)
	} else {
		e.logger.Info("📤 Pushed Dynamic Reddit Search task to scrape_queue",
			"target", redditTarget,
			"vertical", cl.Vertical,
			"priority", 10,
		)
	}

	// 6. Record history & notify monitor
	e.mu.Lock()
	e.history[cl.ClusterID] = time.Now()
	e.mu.Unlock()

	if e.mon != nil {
		e.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("⚡ [ACTIVE ENRICHMENT] Cluster %s ('%s') enriched with %d HN + %d X articles (+%d comments). Enqueued Reddit task '%s'. Heat: %.1f%%",
			cl.ClusterID, cl.CanonicalHeadline, addedHNCount, addedTwitterCount, len(hnComments), redditTarget, cl.HeatScore))
	}

	return true, nil
}
