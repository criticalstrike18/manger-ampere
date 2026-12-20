package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"manger-ampere/internal/compiler"
	"manger-ampere/internal/db"
	"manger-ampere/internal/monitor"
)

type SourceConfigItem struct {
	SourceCode           string `json:"source_code"`
	Vertical             string `json:"vertical"`
	Target               string `json:"target"`
	Name                 string `json:"name"`
	CheckIntervalSeconds int    `json:"check_interval_seconds"`
	RateDelayMs          int    `json:"rate_delay_ms"`
	Priority             int    `json:"priority"`
}

type fxUserResponse struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	User    struct {
		ScreenName string `json:"screen_name"`
		Tweets     int64  `json:"tweets"`
	} `json:"user"`
}

type Scheduler struct {
	sourcesPath string
	store       db.Store
	mon         *monitor.Client
	httpClient  *http.Client
	mu          sync.Mutex
	lastModTime time.Time
	isHalted    bool
	stopChan    chan struct{}

	// Rate limiting & concurrency guard for FxTwitter pre-flight checks
	twitterLock          sync.Mutex
	twitterCooldownUntil time.Time
}

func New(sourcesPath string, store db.Store, mon *monitor.Client) *Scheduler {
	return &Scheduler{
		sourcesPath: sourcesPath,
		store:       store,
		mon:         mon,
		httpClient: &http.Client{
			Timeout: 8 * time.Second,
		},
		stopChan: make(chan struct{}),
	}
}

// Start boots the scheduler, performs initial validation/compilation of sources, and starts the recurring loop
func (s *Scheduler) Start(ctx context.Context) error {
	// 1. Strict Guard Rail: Validate/compile sources before scheduling anything
	if err := s.loadAndSyncSources(ctx); err != nil {
		s.mu.Lock()
		s.isHalted = true
		s.mu.Unlock()
		s.mon.Log(monitor.LogLevelError, fmt.Sprintf("FATAL: %v. Scheduler and queue halted until valid sources configuration is provided.", err))
		return err
	}

	// 2. Initial queue injection for non-twitter sources
	count, err := s.store.EnqueueDueSources(ctx)
	if err != nil {
		s.mon.Log(monitor.LogLevelError, fmt.Sprintf("Failed initial queue enqueue: %v", err))
	} else if count > 0 {
		s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Enqueued %d due tasks into the scrape queue.", count))
	}

	// 3. Initial Twitter pre-flight check (non-blocking)
	go s.checkDueTwitterSources(ctx)

	go s.runLoop(ctx)
	return nil
}

func (s *Scheduler) Stop() {
	close(s.stopChan)
}

func (s *Scheduler) IsHalted() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.isHalted
}

func (s *Scheduler) runLoop(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	reapTicker := time.NewTicker(15 * time.Second)
	pruneTicker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()
	defer reapTicker.Stop()
	defer pruneTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopChan:
			return
		case <-ticker.C:
			// Check for sources directory / file modifications (hot-reload)
			if err := s.checkHotReload(ctx); err != nil {
				s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Hot-reload check error: %v", err))
			}

			if s.IsHalted() {
				continue
			}

			// Enqueue recurring sources (non-twitter)
			enqueued, err := s.store.EnqueueDueSources(ctx)
			if err != nil {
				s.mon.Log(monitor.LogLevelError, fmt.Sprintf("Scheduler enqueue error: %v", err))
			} else if enqueued > 0 {
				s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Scheduled %d due sources into scrape_queue", enqueued))
			}

			// Pre-flight check for due Twitter/X sources (non-blocking)
			go s.checkDueTwitterSources(ctx)

		case <-reapTicker.C:
			// Auto-reap expired leases from dead workers
			reaped, err := s.store.ReapExpiredLeases(ctx)
			if err != nil {
				s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Failed to reap expired leases: %v", err))
			} else if reaped > 0 {
				s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Reaped %d expired task leases from disconnected workers. Reset to READY.", reaped))
			}

		case <-pruneTicker.C:
			// Prune completed tasks older than 3 days to keep table small
			pruned, err := s.store.PruneCompletedQueue(ctx, 3*24*time.Hour)
			if err == nil && pruned > 0 {
				s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Pruned %d completed records from scrape_queue", pruned))
			}
		}
	}
}

// checkDueTwitterSources performs pre-flight checks against api.fxtwitter.com to inspect lifetime tweet counts
// before deciding whether to enqueue them into scrape_queue.
func (s *Scheduler) checkDueTwitterSources(ctx context.Context) {
	// Guard against concurrent overlapping passes
	if !s.twitterLock.TryLock() {
		return
	}
	defer s.twitterLock.Unlock()

	// Check if api.fxtwitter.com is in 429 rate limit cooldown
	s.mu.Lock()
	cooldown := s.twitterCooldownUntil
	s.mu.Unlock()

	if time.Now().Before(cooldown) {
		s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("⚠️ [PRE-FLIGHT COOLDOWN] api.fxtwitter.com in rate-limit cooldown until %v. Skipping pre-flight check.", cooldown.Format("15:04:05")))
		return
	}

	dueSources, err := s.store.GetDueTwitterSources(ctx)
	if err != nil {
		s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Failed querying due Twitter sources: %v", err))
		return
	}
	if len(dueSources) == 0 {
		return
	}

	for _, src := range dueSources {
		select {
		case <-ctx.Done():
			return
		case <-s.stopChan:
			return
		default:
		}

		cleanUser := strings.TrimPrefix(strings.TrimSpace(src.Target), "@")
		if cleanUser == "" {
			continue
		}

		// Rule 1: Cold start / un-watermarked account (since_timestamp <= 0)
		// User directive: If amount of tweets is zero, add to queue directly for the first time without calling FxTwitter.
		if src.SinceTimestamp <= 0 {
			if err := s.store.EnqueueSource(ctx, src); err != nil {
				s.mon.Log(monitor.LogLevelError, fmt.Sprintf("Failed enqueueing initial Twitter @%s: %v", cleanUser, err))
			} else {
				s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("🆕 [INITIAL ENQUEUE] Twitter user @%s has 0 recorded tweets. Enqueueing directly without pre-flight.", cleanUser))
			}
			continue
		}

		// Rule 2: Active watermarked account (since_timestamp > 0) -> Perform pre-flight check against api.fxtwitter.com
		lifetimeTweets, statusCode, err := s.fetchFxTwitterLifetimeTweets(ctx, cleanUser)
		if err != nil {
			if statusCode == http.StatusTooManyRequests {
				// FxTwitter 429 Too Many Requests -> Halt pre-flight loop immediately and back off 10 minutes
				s.mu.Lock()
				s.twitterCooldownUntil = time.Now().Add(10 * time.Minute)
				s.mu.Unlock()
				s.mon.Log(monitor.LogLevelWarn, "🛑 [PRE-FLIGHT RATE LIMIT] api.fxtwitter.com returned 429 Too Many Requests. Halting pre-flight checks for 10 minutes.")
				return
			}

			if statusCode == http.StatusNotFound {
				// 404 Not Found -> Account deleted, banned, or renamed
				// Touch source with last_scraped_at so it doesn't spam FxTwitter or queue for 24 hours
				_ = s.store.TouchSource(ctx, src.ID, src.SinceTimestamp)
				s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("⚠️ [PRE-FLIGHT 404] Twitter user @%s returned 404 (deleted/suspended). Backing off for 24h.", cleanUser))
				time.Sleep(200 * time.Millisecond)
				continue
			}

			// Other transient error (network hiccup / timeout) -> Enqueue as fallback so scraping is never starved
			s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("⚠️ [PRE-FLIGHT] FxTwitter pre-check failed for @%s: %v. Enqueueing as fallback.", cleanUser, err))
			if err := s.store.EnqueueSource(ctx, src); err != nil {
				s.mon.Log(monitor.LogLevelError, fmt.Sprintf("Failed fallback enqueuing Twitter @%s: %v", cleanUser, err))
			}
			time.Sleep(250 * time.Millisecond)
			continue
		}

		// Watermark check: If known lifetime tweets hasn't changed, skip enqueuing!
		if lifetimeTweets > 0 && lifetimeTweets <= src.SinceTimestamp {
			// Touch source to advance last_scraped_at so it respects check_interval_seconds
			if err := s.store.TouchSource(ctx, src.ID, lifetimeTweets); err != nil {
				s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Failed touching Twitter source @%s: %v", cleanUser, err))
			}
			s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("⚡ [PRE-FLIGHT SKIP] Twitter user @%s lifetime tweets (%d) <= recorded (%d). Zero new tweets, skipping scrape queue.", cleanUser, lifetimeTweets, src.SinceTimestamp))
		} else {
			// New tweets detected!
			if err := s.store.EnqueueSource(ctx, src); err != nil {
				s.mon.Log(monitor.LogLevelError, fmt.Sprintf("Failed enqueuing Twitter @%s with new tweets (%d > %d): %v", cleanUser, lifetimeTweets, src.SinceTimestamp, err))
			} else {
				s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("🔔 [PRE-FLIGHT TRIGGER] Twitter user @%s new tweets detected (%d > %d). Added to scrape queue.", cleanUser, lifetimeTweets, src.SinceTimestamp))
			}
		}

		time.Sleep(250 * time.Millisecond) // Friendly 250ms throttle between FxTwitter checks (max 4 req/sec)
	}
}

func (s *Scheduler) fetchFxTwitterLifetimeTweets(ctx context.Context, username string) (int64, int, error) {
	reqURL := fmt.Sprintf("https://api.fxtwitter.com/%s", url.PathEscape(username))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return 0, 0, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (compatible; EvinousManager/1.0)")

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return 0, resp.StatusCode, fmt.Errorf("HTTP status %d", resp.StatusCode)
	}

	var data fxUserResponse
	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		return 0, resp.StatusCode, fmt.Errorf("decode error: %w", err)
	}

	if data.User.Tweets <= 0 && data.Code != 200 {
		return 0, data.Code, fmt.Errorf("fxtwitter returned code %d: %s", data.Code, data.Message)
	}

	return data.User.Tweets, http.StatusOK, nil
}

func (s *Scheduler) loadAndSyncSources(ctx context.Context) error {
	info, err := os.Stat(s.sourcesPath)
	if err != nil {
		return fmt.Errorf("sources path is missing at '%s'", s.sourcesPath)
	}

	var sources []db.Source
	var modTime time.Time

	if info.IsDir() {
		// Directory mode: compile all topic files in directory
		compiledSources, stats, err := compiler.CompileDirectory(s.sourcesPath)
		if err != nil {
			return fmt.Errorf("failed to compile sources directory '%s': %w", s.sourcesPath, err)
		}
		sources = compiledSources

		// Write main_sources.generated.json for inspection and transparency
		genPath := filepath.Join(s.sourcesPath, "main_sources.generated.json")
		_ = compiler.WriteGeneratedCatalog(genPath, sources)

		modTime = s.getDirMaxModTime(s.sourcesPath)
		s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Compiled %d deduplicated sources from %d topic files in '%s' (Merged %d duplicates)",
			stats.TotalCompiled, stats.FilesScanned, s.sourcesPath, stats.DuplicatesMerged))
	} else {
		// Single file mode: compile file (supports both RegistryDocument and legacy flat list)
		compiledSources, _, err := compiler.CompileFiles([]string{s.sourcesPath})
		if err == nil && len(compiledSources) > 0 {
			sources = compiledSources
		} else {
			// Fallback: direct legacy JSON unmarshal
			data, err := os.ReadFile(s.sourcesPath)
			if err != nil {
				return fmt.Errorf("failed to read '%s': %w", s.sourcesPath, err)
			}
			var items []SourceConfigItem
			if err := json.Unmarshal(data, &items); err != nil {
				return fmt.Errorf("sources configuration at '%s' contains invalid JSON: %w", s.sourcesPath, err)
			}
			if len(items) == 0 {
				return fmt.Errorf("sources configuration is empty (0 sources configured)")
			}
			for _, it := range items {
				if it.SourceCode == "" || it.Target == "" {
					return fmt.Errorf("invalid source entry: missing source_code or target")
				}
				interval := it.CheckIntervalSeconds
				if interval <= 0 {
					interval = 3600
				}
				delay := it.RateDelayMs
				if delay <= 0 {
					delay = 1000
				}
				prio := it.Priority
				if prio <= 0 {
					prio = 5
				}
				sources = append(sources, db.Source{
					SourceCode:           it.SourceCode,
					Vertical:             it.Vertical,
					Target:               it.Target,
					Name:                 it.Name,
					CheckIntervalSeconds: interval,
					RateDelayMs:          delay,
					Priority:             prio,
					IsActive:             true,
				})
			}
		}
		modTime = info.ModTime()
	}

	if len(sources) == 0 {
		return fmt.Errorf("zero sources were loaded from '%s'", s.sourcesPath)
	}

	// Atomic sync to database (preserves historical watermarks!)
	if err := s.store.SyncSources(ctx, sources); err != nil {
		return fmt.Errorf("failed syncing sources into database: %w", err)
	}

	s.mu.Lock()
	s.lastModTime = modTime
	s.isHalted = false
	s.mu.Unlock()

	s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Validated and synced %d sources into active catalog", len(sources)))
	return nil
}

func (s *Scheduler) checkHotReload(ctx context.Context) error {
	info, err := os.Stat(s.sourcesPath)
	if err != nil {
		s.mu.Lock()
		s.isHalted = true
		s.mu.Unlock()
		return fmt.Errorf("sources path unreadable: %w", err)
	}

	s.mu.Lock()
	lastMod := s.lastModTime
	s.mu.Unlock()

	var currentMod time.Time
	if info.IsDir() {
		currentMod = s.getDirMaxModTime(s.sourcesPath)
	} else {
		currentMod = info.ModTime()
	}

	if currentMod.After(lastMod) {
		s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Detected modification in %s. Performing hot-reload...", s.sourcesPath))
		if err := s.loadAndSyncSources(ctx); err != nil {
			s.mon.Log(monitor.LogLevelError, fmt.Sprintf("Hot-reload rejected: %v. Retaining previous valid configuration.", err))
			return err
		}
		s.mon.Log(monitor.LogLevelInfo, "Hot-reload completed successfully.")
	}

	return nil
}

func (s *Scheduler) getDirMaxModTime(dirPath string) time.Time {
	maxTime := time.Time{}
	entries, err := os.ReadDir(dirPath)
	if err != nil {
		return maxTime
	}
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(strings.ToLower(e.Name()), ".json") {
			if strings.Contains(e.Name(), "generated") || strings.Contains(e.Name(), "compiled") {
				continue
			}
			if info, err := e.Info(); err == nil {
				if info.ModTime().After(maxTime) {
					maxTime = info.ModTime()
				}
			}
		}
	}
	return maxTime
}
