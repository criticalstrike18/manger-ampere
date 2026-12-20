package compiler

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"manger-ampere/internal/db"
)

// RegistryDocument maps the standardized schema for each vertical topic file.
type RegistryDocument struct {
	Schema      string      `json:"$schema,omitempty"`
	Title       string      `json:"title"`
	Vertical    string      `json:"vertical"`
	Version     string      `json:"version"`
	LastUpdated string      `json:"last_updated"`
	CoreLaw     interface{} `json:"core_law,omitempty"`
	TierKey     interface{} `json:"tier_key,omitempty"`
	Archetypes  []Archetype `json:"archetypes"`
}

type Archetype struct {
	ID          int              `json:"id"`
	Name        string           `json:"name"`
	Slug        string           `json:"slug"`
	Description string           `json:"description"`
	Reddit      []RedditItem     `json:"reddit"`
	XTwitter    []TwitterItem    `json:"x_twitter"`
	XExperts    []TwitterItem    `json:"x_experts,omitempty"` // alias for AI vertical
	Newsletters []NewsletterItem `json:"substack_and_newsletters"`
	RSSFeeds    []NewsletterItem `json:"rss_feeds,omitempty"` // alias for startups vertical
	Bluesky     []BlueskyItem    `json:"bluesky"`
}

type RedditItem struct {
	Subreddit            string `json:"subreddit"`
	Tier                 string `json:"tier,omitempty"`
	Role                 string `json:"role,omitempty"`
	URL                  string `json:"url,omitempty"`
	Priority             int    `json:"priority,omitempty"`
	CheckIntervalSeconds int    `json:"check_interval_seconds,omitempty"`
	RateDelayMs          int    `json:"rate_delay_ms,omitempty"`
}

type TwitterItem struct {
	Handle               string `json:"handle"`
	Name                 string `json:"name,omitempty"`
	Tier                 string `json:"tier,omitempty"`
	Role                 string `json:"role,omitempty"`
	URL                  string `json:"url,omitempty"`
	Priority             int    `json:"priority,omitempty"`
	CheckIntervalSeconds int    `json:"check_interval_seconds,omitempty"`
	RateDelayMs          int    `json:"rate_delay_ms,omitempty"`
}

type NewsletterItem struct {
	Title                string `json:"title,omitempty"`
	Name                 string `json:"name,omitempty"` // alias in RSS feeds
	FeedURL              string `json:"feed_url"`
	WebURL               string `json:"web_url,omitempty"`
	Tier                 string `json:"tier,omitempty"`
	Priority             int    `json:"priority,omitempty"`
	CheckIntervalSeconds int    `json:"check_interval_seconds,omitempty"`
	RateDelayMs          int    `json:"rate_delay_ms,omitempty"`
}

type BlueskyItem struct {
	Handle               string `json:"handle"`
	Name                 string `json:"name,omitempty"`
	EndpointRSS          string `json:"endpoint_rss,omitempty"`
	EndpointXRPC         string `json:"endpoint_xrpc,omitempty"`
	Tier                 string `json:"tier,omitempty"`
	Priority             int    `json:"priority,omitempty"`
	CheckIntervalSeconds int    `json:"check_interval_seconds,omitempty"`
	RateDelayMs          int    `json:"rate_delay_ms,omitempty"`
}

type CompilationStats struct {
	FilesScanned      int            `json:"files_scanned"`
	RawItemsCount     int            `json:"raw_items_count"`
	TotalCompiled     int            `json:"total_compiled"`
	DuplicatesMerged  int            `json:"duplicates_merged"`
	PlatformBreakdown map[string]int `json:"platform_breakdown"`
}

type dedupKey struct {
	sourceCode string
	targetKey  string
}

var parenRegex = regexp.MustCompile(`\s*\(.*?\)`)

func tierToPriority(tier string, defaultPrio int) int {
	t := strings.ToUpper(strings.TrimSpace(tier))
	if strings.Contains(t, "1") {
		return 9
	}
	if strings.Contains(t, "2") {
		return 8
	}
	if strings.Contains(t, "3") {
		return 6
	}
	if strings.Contains(t, "4") {
		return 5
	}
	return defaultPrio
}

func tierToInterval(tier string, defaultInterval int) int {
	t := strings.ToUpper(strings.TrimSpace(tier))
	if strings.Contains(t, "1") {
		return 3600
	}
	if strings.Contains(t, "2") {
		return 7200
	}
	if strings.Contains(t, "3") {
		return 14400
	}
	if strings.Contains(t, "4") {
		return 21600
	}
	return defaultInterval
}

// CompileDirectory scans a directory for all .json files and compiles them into a unified, deduplicated catalog.
func CompileDirectory(dirPath string) ([]db.Source, CompilationStats, error) {
	entries, err := os.ReadDir(dirPath)
	if err != nil {
		return nil, CompilationStats{}, fmt.Errorf("failed to read sources directory '%s': %w", dirPath, err)
	}

	var jsonFiles []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(strings.ToLower(e.Name()), ".json") {
			// Ignore generated cache files
			if strings.Contains(e.Name(), "generated") || strings.Contains(e.Name(), "compiled") {
				continue
			}
			jsonFiles = append(jsonFiles, filepath.Join(dirPath, e.Name()))
		}
	}

	if len(jsonFiles) == 0 {
		return nil, CompilationStats{}, fmt.Errorf("no source .json files found in directory '%s'", dirPath)
	}

	return CompileFiles(jsonFiles)
}

// CompileFiles compiles and deduplicates sources from the given slice of JSON file paths.
func CompileFiles(files []string) ([]db.Source, CompilationStats, error) {
	stats := CompilationStats{
		FilesScanned:      len(files),
		PlatformBreakdown: make(map[string]int),
	}

	compiledMap := make(map[dedupKey]*db.Source)

	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			return nil, stats, fmt.Errorf("failed to read source file '%s': %w", file, err)
		}

		// Try parsing as RegistryDocument
		var doc RegistryDocument
		if err := json.Unmarshal(data, &doc); err != nil || len(doc.Archetypes) == 0 {
			// Backward compatibility: try parsing as legacy flat []db.Source
			var legacyList []db.Source
			if err2 := json.Unmarshal(data, &legacyList); err2 == nil && len(legacyList) > 0 {
				for _, s := range legacyList {
					stats.RawItemsCount++
					key := dedupKey{
						sourceCode: s.SourceCode,
						targetKey:  strings.ToLower(strings.TrimSpace(s.Target)),
					}
					mergeSource(compiledMap, key, s, &stats)
				}
				continue
			}
			return nil, stats, fmt.Errorf("file '%s' is neither a valid RegistryDocument nor a legacy Source list: %v", file, err)
		}

		vertical := strings.TrimPrefix(strings.TrimSpace(doc.Vertical), "content_")
		if vertical == "content" || vertical == "entertainments" {
			vertical = "entertainment"
		}
		if vertical == "startups" || vertical == "investments" {
			vertical = "startup"
		}
		if vertical == "" {
			vertical = "general"
		}

		for _, arch := range doc.Archetypes {
			// 1. Reddit
			for _, r := range arch.Reddit {
				sub := strings.TrimSpace(r.Subreddit)
				sub = strings.TrimPrefix(sub, "r/")
				sub = parenRegex.ReplaceAllString(sub, "")
				sub = strings.TrimSpace(sub)
				if sub == "" {
					continue
				}
				stats.RawItemsCount++

				prio := r.Priority
				if prio <= 0 {
					prio = tierToPriority(r.Tier, 8)
				}
				interval := r.CheckIntervalSeconds
				if interval <= 0 {
					interval = tierToInterval(r.Tier, 3600)
				}
				delay := r.RateDelayMs
				if delay <= 0 {
					delay = 1500
				}

				src := db.Source{
					SourceCode:           "reddit",
					Vertical:             vertical,
					Target:               sub,
					Name:                 fmt.Sprintf("r/%s", sub),
					Priority:             prio,
					CheckIntervalSeconds: interval,
					RateDelayMs:          delay,
					IsActive:             true,
				}
				key := dedupKey{sourceCode: "reddit", targetKey: strings.ToLower(sub)}
				mergeSource(compiledMap, key, src, &stats)
			}

			// 2. Twitter / X (support both x_twitter and x_experts)
			twList := append([]TwitterItem{}, arch.XTwitter...)
			twList = append(twList, arch.XExperts...)
			for _, tw := range twList {
				h := strings.TrimSpace(tw.Handle)
				h = strings.TrimPrefix(h, "@")
				h = parenRegex.ReplaceAllString(h, "")
				h = strings.TrimSpace(h)
				if h == "" {
					continue
				}
				stats.RawItemsCount++

				prio := tw.Priority
				if prio <= 0 {
					prio = tierToPriority(tw.Tier, 8)
				}
				interval := tw.CheckIntervalSeconds
				if interval <= 0 {
					interval = tierToInterval(tw.Tier, 7200)
				}
				delay := tw.RateDelayMs
				if delay <= 0 {
					delay = 1500
				}

				name := strings.TrimSpace(tw.Name)
				if name == "" {
					name = h
				}

				src := db.Source{
					SourceCode:           "twitter_x",
					Vertical:             vertical,
					Target:               h,
					Name:                 fmt.Sprintf("%s on X", name),
					Priority:             prio,
					CheckIntervalSeconds: interval,
					RateDelayMs:          delay,
					IsActive:             true,
				}
				key := dedupKey{sourceCode: "twitter_x", targetKey: strings.ToLower(h)}
				mergeSource(compiledMap, key, src, &stats)
			}

			// 3. RSS / Substack / Newsletters
			rssList := append([]NewsletterItem{}, arch.Newsletters...)
			rssList = append(rssList, arch.RSSFeeds...)
			for _, rss := range rssList {
				u := strings.TrimSpace(rss.FeedURL)
				if u == "" {
					continue
				}
				stats.RawItemsCount++

				prio := rss.Priority
				if prio <= 0 {
					prio = tierToPriority(rss.Tier, 7)
				}
				interval := rss.CheckIntervalSeconds
				if interval <= 0 {
					interval = tierToInterval(rss.Tier, 3600)
				}
				delay := rss.RateDelayMs
				if delay <= 0 {
					delay = 1000
				}

				title := strings.TrimSpace(rss.Title)
				if title == "" {
					title = strings.TrimSpace(rss.Name)
				}
				if title == "" {
					title = u
				}

				src := db.Source{
					SourceCode:           "rss",
					Vertical:             vertical,
					Target:               u,
					Name:                 title,
					Priority:             prio,
					CheckIntervalSeconds: interval,
					RateDelayMs:          delay,
					IsActive:             true,
				}
				key := dedupKey{sourceCode: "rss", targetKey: strings.ToLower(u)}
				mergeSource(compiledMap, key, src, &stats)
			}

			// 4. Bluesky
			for _, b := range arch.Bluesky {
				h := strings.TrimSpace(b.Handle)
				if h == "" {
					h = strings.TrimSpace(b.EndpointRSS)
				}
				if h == "" {
					continue
				}
				stats.RawItemsCount++

				prio := b.Priority
				if prio <= 0 {
					prio = tierToPriority(b.Tier, 6)
				}
				interval := b.CheckIntervalSeconds
				if interval <= 0 {
					interval = tierToInterval(b.Tier, 7200)
				}
				delay := b.RateDelayMs
				if delay <= 0 {
					delay = 1000
				}

				name := strings.TrimSpace(b.Name)
				if name == "" {
					name = h
				}

				src := db.Source{
					SourceCode:           "bluesky",
					Vertical:             vertical,
					Target:               h,
					Name:                 fmt.Sprintf("%s on Bluesky", name),
					Priority:             prio,
					CheckIntervalSeconds: interval,
					RateDelayMs:          delay,
					IsActive:             true,
				}
				key := dedupKey{sourceCode: "bluesky", targetKey: strings.ToLower(h)}
				mergeSource(compiledMap, key, src, &stats)
			}
		}
	}

	result := make([]db.Source, 0, len(compiledMap))
	for _, s := range compiledMap {
		result = append(result, *s)
		stats.PlatformBreakdown[s.SourceCode]++
	}

	// Stable sort by Priority descending, then SourceCode, then Target
	sort.Slice(result, func(i, j int) bool {
		if result[i].Priority != result[j].Priority {
			return result[i].Priority > result[j].Priority
		}
		if result[i].SourceCode != result[j].SourceCode {
			return result[i].SourceCode < result[j].SourceCode
		}
		return result[i].Target < result[j].Target
	})

	stats.TotalCompiled = len(result)
	return result, stats, nil
}

func mergeSource(m map[dedupKey]*db.Source, key dedupKey, incoming db.Source, stats *CompilationStats) {
	existing, found := m[key]
	if !found {
		m[key] = &incoming
		return
	}

	// Duplicate encountered! Reconcile conflicts:
	stats.DuplicatesMerged++

	// 1. Highest priority wins
	if incoming.Priority > existing.Priority {
		existing.Priority = incoming.Priority
	}

	// 2. Most frequent check interval wins
	if incoming.CheckIntervalSeconds > 0 && incoming.CheckIntervalSeconds < existing.CheckIntervalSeconds {
		existing.CheckIntervalSeconds = incoming.CheckIntervalSeconds
	}

	// 3. Safer (longer) rate delay wins to prevent blocking
	if incoming.RateDelayMs > existing.RateDelayMs {
		existing.RateDelayMs = incoming.RateDelayMs
	}

	// 4. Combine verticals if different (e.g. "ai,software")
	if incoming.Vertical != "" && !strings.Contains(existing.Vertical, incoming.Vertical) {
		existing.Vertical = existing.Vertical + "," + incoming.Vertical
	}

	// 5. Prefer more descriptive name
	if len(incoming.Name) > len(existing.Name) {
		existing.Name = incoming.Name
	}
}

// WriteGeneratedCatalog writes the compiled sources to a JSON file formatted for inspection or flat loading.
func WriteGeneratedCatalog(outputPath string, sources []db.Source) error {
	data, err := json.MarshalIndent(sources, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to serialize compiled sources: %w", err)
	}
	return os.WriteFile(outputPath, data, 0644)
}
