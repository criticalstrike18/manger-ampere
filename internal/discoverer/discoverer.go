package discoverer

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"manger-ampere/internal/db"
	"manger-ampere/internal/monitor"
	"manger-ampere/proto/scraperpb"
)

var (
	wordRegex = regexp.MustCompile(`\b[A-Za-z0-9\-\.]{3,}\b`)
	stopWords = map[string]bool{
		"the": true, "and": true, "for": true, "that": true, "this": true,
		"with": true, "from": true, "your": true, "have": true, "more": true,
		"will": true, "about": true, "after": true, "into": true, "says": true,
		"what": true, "when": true, "where": true, "which": true, "their": true,
		"over": true, "than": true, "then": true, "also": true, "could": true,
		"would": true, "should": true, "first": true, "some": true, "most": true,
		"http": true, "https": true, "com": true, "org": true, "net": true,
		"news": true, "post": true, "tech": true, "read": true, "view": true,
		"here": true, "been": true, "were": true, "they": true, "show": true,
	}

	verticalSubreddits = map[string]string{
		"ai":             "LocalLLaMA,MachineLearning,artificial,Singularity",
		"entertainment":  "television,movies,boxoffice,anime",
		"entertainments": "television,movies,boxoffice,anime",
		"startups":       "startups,entrepreneur,ycombinator",
		"investments":    "venturecapital,investing,stocks",
		"software":       "programming,golang,webdev,technology",
	}
)

// Discoverer tracks trending keywords in article streams and synthesizes dynamic search tasks
type Discoverer struct {
	store       db.Store
	mon         *monitor.Client
	mu          sync.Mutex
	seenHistory map[string]time.Time // vertical:keyword -> last enqueued
	termCounts  map[string]int       // vertical:keyword -> count
}

func New(store db.Store, mon *monitor.Client) *Discoverer {
	return &Discoverer{
		store:       store,
		mon:         mon,
		seenHistory: make(map[string]time.Time),
		termCounts:  make(map[string]int),
	}
}

// ProcessArticles extracts trending keywords from ingested articles and triggers dynamic forum discovery
func (d *Discoverer) ProcessArticles(ctx context.Context, articles []*scraperpb.Article, sourceCode, vertical string) {
	if len(articles) == 0 || vertical == "" {
		return
	}

	// Do not recursively trigger discovery from search tasks
	if strings.HasPrefix(sourceCode, "search") {
		return
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	now := time.Now().UTC()

	// Clean up history older than 6 hours
	for k, t := range d.seenHistory {
		if now.Sub(t) > 6*time.Hour {
			delete(d.seenHistory, k)
		}
	}

	for _, art := range articles {
		title := art.Title
		words := wordRegex.FindAllString(title, -1)
		for _, w := range words {
			lower := strings.ToLower(w)
			if stopWords[lower] || len(lower) < 4 {
				continue
			}

			// Prioritize capitalized entities or distinctive acronyms
			isCapitalized := len(w) > 0 && w[0] >= 'A' && w[0] <= 'Z'
			if !isCapitalized && len(lower) < 6 {
				continue
			}

			key := vertical + ":" + lower
			d.termCounts[key]++

			// Trigger discovery search if term appears >= 2 times and hasn't been searched in 6 hours
			if d.termCounts[key] >= 2 {
				lastEnqueued, seen := d.seenHistory[key]
				if !seen || now.Sub(lastEnqueued) > 6*time.Hour {
					d.seenHistory[key] = now
					d.termCounts[key] = 0 // Reset counter

					keyword := w
					subs := verticalSubreddits[vertical]
					if subs == "" {
						subs = "technology,news"
					}

					// 1. Enqueue dynamic Reddit search task
					redditTarget := fmt.Sprintf("search:%s:%s", keyword, subs)
					if err := d.store.EnqueueDynamicTask(ctx, "reddit", vertical, redditTarget, 6, 10, 2000); err == nil {
						d.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Discoverability Loop: Enqueued Reddit topic search [%s] for vertical '%s'", redditTarget, vertical))
					}

					// 2. Enqueue dynamic Hacker News search task (if tech/ai/startups/software)
					if vertical == "ai" || vertical == "software" || vertical == "startups" {
						hnTarget := keyword
						if err := d.store.EnqueueDynamicTask(ctx, "hacker_news", vertical, hnTarget, 6, 10, 1500); err == nil {
							d.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Discoverability Loop: Enqueued HN discussion search [%s] for vertical '%s'", hnTarget, vertical))
						}
					}
				}
			}
		}
	}
}
