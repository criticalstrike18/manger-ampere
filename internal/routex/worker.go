package routex

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"manger-ampere/internal/breaker"
	"manger-ampere/internal/db"
	"manger-ampere/internal/hygiene"
	"manger-ampere/internal/monitor"
)

// Worker continuously processes Twitter tasks from the database queue
// while strictly adhering to the Human Governor's 5 daily browsing slots and pacing.
type Worker struct {
	gov            *Governor
	client         *Client
	store          db.Store
	mon            *monitor.Client
	breaker        *breaker.CircuitBreaker
	stopChan       chan struct{}
	mu             sync.Mutex
	running        bool
	lastStateLog   string
	lastBreakerLog time.Time
}

func NewWorker(gov *Governor, routeXURL string, store db.Store, mon *monitor.Client) *Worker {
	cb := breaker.New(breaker.Config{
		Name:             "routex-client",
		FailureThreshold: 3,
		SuccessThreshold: 1,
		BaseBackoff:      60 * time.Second,
		MaxBackoff:       15 * time.Minute,
	})

	return &Worker{
		gov:      gov,
		client:   NewClient(routeXURL),
		store:    store,
		mon:      mon,
		breaker:  cb,
		stopChan: make(chan struct{}),
	}
}

func (w *Worker) Start(ctx context.Context) {
	w.mu.Lock()
	if w.running {
		w.mu.Unlock()
		return
	}
	w.running = true
	w.mu.Unlock()

	w.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("🛡️ [ROUTE-X INITIALIZED] Human Governor active across 5 daily slots in %s (randomized 15-25 profiles/session).", w.gov.Location().String()))
	go w.run(ctx)
}

func (w *Worker) Stop() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.running {
		return
	}
	w.running = false
	close(w.stopChan)
}

func (w *Worker) run(ctx context.Context) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-w.stopChan:
			return
		case <-ticker.C:
			w.processCycle(ctx)
		}
	}
}

func (w *Worker) processCycle(ctx context.Context) {
	now := time.Now()
	allowed, reason, nextSlot := w.gov.CanRequest(now)

	if !allowed {
		stateMsg := fmt.Sprintf("%s|%s", reason, nextSlot.Format("15:04 MST"))
		if stateMsg != w.lastStateLog {
			w.lastStateLog = stateMsg
			if reason == "slot_quota_reached" {
				curCount := w.gov.GetCurrentSessionCount(now)
				curLimit := w.gov.GetCurrentSessionLimit(now)
				w.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("🛌 [ROUTE-X GOVERNOR] Slot session quota reached (%d/%d profiles). Entering human rest until next slot at %s.",
					curCount, curLimit, nextSlot.In(w.gov.Location()).Format("15:04 MST")))
			} else {
				w.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("🌘 [ROUTE-X GOVERNOR] Phone is idle outside active browsing slots. Next slot opens at %s.",
					nextSlot.In(w.gov.Location()).Format("15:04 MST")))
			}
		}
		return
	}

	w.lastStateLog = ""

	// Circuit breaker check: pause leasing if Route-X is down
	if !w.breaker.Allow() {
		if time.Since(w.lastBreakerLog) >= 2*time.Minute {
			w.lastBreakerLog = time.Now()
			w.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("⚠️ [ROUTE-X CIRCUIT OPEN] Route-X service unreachable (failures: %d). Pausing Twitter leases until %s.",
				w.breaker.ConsecutiveFailures(), w.breaker.NextRetry().Format("15:04:05 MST")))
		}
		return
	}

	// Attempt to claim next ready Twitter task
	task, err := w.store.LeaseNextTwitterTask(ctx, "manager-routex", 300*time.Second)
	if err != nil {
		w.mon.Log(monitor.LogLevelError, fmt.Sprintf("Failed leasing next Twitter task: %v", err))
		return
	}
	if task == nil {
		// Queue has no Twitter tasks ready
		return
	}

	slot := w.gov.CurrentSlot(now)
	slotName := "Active Slot"
	if slot != nil {
		slotName = slot.Name
	}

	w.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("📱 [ROUTE-X LEASE] Claimed @%s for human browsing session [%s].", task.Target, slotName))

	// Execute call to Route-X
	resp, err := w.client.FetchUserTweets(ctx, task.Target, 48, 20, task.SinceTimestamp)
	if err != nil {
		tripped := w.breaker.RecordFailure(err)
		if tripped {
			w.mon.Log(monitor.LogLevelError, fmt.Sprintf("🚨 [ROUTE-X TRIPPED] Repeated failures to Route-X (%v). Circuit OPEN. Next retry at %s.",
				err, w.breaker.NextRetry().Format("15:04:05 MST")))
		} else {
			w.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("⚠️ [ROUTE-X FAIL] Route-X request for @%s failed: %v. Applying 15m cooldown.", task.Target, err))
		}
		_ = w.store.CooldownTask(ctx, task.ID, 15*time.Minute)
		time.Sleep(w.gov.PacingDelay())
		return
	}

	// Successful interaction: record to breaker
	recovered := w.breaker.RecordSuccess()
	if recovered {
		w.mon.Log(monitor.LogLevelInfo, "✅ [ROUTE-X RECOVERED] Route-X connectivity restored. Circuit CLOSED, resuming normal Twitter scraping.")
	}

	// Transform tweets to articles and apply hygiene filtering
	var articles []*db.ArticleRecord
	var latestSeenID string

	for _, tw := range resp.Tweets {
		if isNewerTweetID(tw.ID, latestSeenID) {
			latestSeenID = tw.ID
		}

		cleanText, keep, _ := hygiene.CleanAndEvaluateTweet(tw.Text)
		if !keep {
			continue
		}

		title := strings.TrimSpace(cleanText)
		if len(title) > 100 {
			title = title[:100] + "..."
		}

		pubTime := tw.PublishedAt
		if pubTime.IsZero() && tw.PublishedAtUnix > 0 {
			pubTime = time.Unix(tw.PublishedAtUnix, 0).UTC()
		}

		articleURL := tw.URL
		if articleURL == "" {
			articleURL = fmt.Sprintf("https://x.com/%s/status/%s", tw.AuthorHandle, tw.ID)
		}

		articles = append(articles, &db.ArticleRecord{
			ID:            fmt.Sprintf("tw_%s", tw.ID),
			SourceCode:    "twitter_x",
			Vertical:      task.Vertical,
			Title:         title,
			URL:           articleURL,
			Author:        tw.AuthorHandle,
			PublishedAt:   &pubTime,
			Summary:       cleanText,
			Content:       cleanText,
			Score:         tw.Score,
			CommentsCount: tw.Replies,
			RetweetsCount: tw.Retweets,
			Tags:          []string{"twitter", task.Vertical},
			Metadata: map[string]string{
				"author_name": tw.AuthorName,
				"source_used": resp.SourceUsed,
				"engine":      "routex",
			},
			ExtractedAt: time.Now().UTC(),
		})
	}

	if len(articles) > 0 {
		newCount, updatedCount, err := w.store.UpsertArticles(ctx, articles)
		if err != nil {
			w.mon.Log(monitor.LogLevelError, fmt.Sprintf("Failed upserting Route-X articles for @%s: %v", task.Target, err))
		} else {
			w.mon.RecordArticleIngestion(newCount, updatedCount, "twitter_x", task.Target)
		}
	}

	// Update source watermark and complete task
	newSinceTS := task.SinceTimestamp
	if resp.CurrentTweetCount > newSinceTS {
		newSinceTS = resp.CurrentTweetCount
	} else if newSinceTS <= 0 {
		if cnt, err := w.client.FetchFxTwitterLifetimeTweets(ctx, task.Target); err == nil && cnt > 0 {
			newSinceTS = cnt
		}
	}

	watermark := db.SourceWatermark{
		LastSeenID:     latestSeenID,
		SinceTimestamp: newSinceTS,
	}
	_ = w.store.CompleteTask(ctx, task.ID, task.SourceID, watermark)

	sessionCount, sessionLimit := w.gov.RecordRequest(time.Now())
	w.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("✅ [ROUTE-X SCRAPED] @%s completed (%d tweets, %d substantive, since=%d). Session progress: %d/%d profiles.",
		task.Target, len(resp.Tweets), len(articles), newSinceTS, sessionCount, sessionLimit))

	// Human browsing dwell pacing delay with jitter
	pacingDelay := w.gov.PacingDelay()
	w.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("⏳ [ROUTE-X PACING] Human browsing rest for %v before next task...", pacingDelay.Round(time.Millisecond)))
	time.Sleep(pacingDelay)
}

func isNewerTweetID(candidate, current string) bool {
	if candidate == "" {
		return false
	}
	if current == "" {
		return true
	}
	if len(candidate) != len(current) {
		return len(candidate) > len(current)
	}
	return candidate > current
}
