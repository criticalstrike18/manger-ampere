package jev

import (
	"context"
	"fmt"
	"sync"
	"time"

	"manger-ampere/internal/breaker"
	"manger-ampere/internal/db"
	"manger-ampere/internal/monitor"
)

// Service runs the background evaluation worker loop and provides synchronous batch evaluation
type Service struct {
	client      *Client
	store       db.Store
	mon         *monitor.Client
	breaker     *breaker.CircuitBreaker
	batchSize   int
	interval    time.Duration
	concurrency int
	stopChan    chan struct{}
	wg          sync.WaitGroup
	lastOpenLog time.Time
}

// Config parameters for the Jev Service
type Config struct {
	BaseURL             string
	Token               string
	BatchSize           int
	IntervalSec         int
	Concurrency         int
	CloudflareClefURL   string
	CloudflareToken     string
	CloudflareAccountID string
	CloudflareModel     string
	FallbackEnabled     bool
}

// NewService instantiates a Jev filtering service with an integrated circuit breaker and Cloudflare Clef fallback
func NewService(cfg Config, store db.Store, mon *monitor.Client) *Service {
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = 30
	}
	intervalSec := cfg.IntervalSec
	if intervalSec <= 0 {
		intervalSec = 180 // 3 minutes default
	}
	concurrency := cfg.Concurrency
	if concurrency <= 0 {
		concurrency = 5
	}

	client := NewClientWithConfig(ClientConfig{
		BaseURL:             cfg.BaseURL,
		Token:               cfg.Token,
		Timeout:             25 * time.Second,
		FallbackEnabled:     cfg.FallbackEnabled,
		CloudflareClefURL:   cfg.CloudflareClefURL,
		CloudflareToken:     cfg.CloudflareToken,
		CloudflareAccountID: cfg.CloudflareAccountID,
		CloudflareModel:     cfg.CloudflareModel,
	})

	cb := breaker.New(breaker.Config{
		Name:             "airouter-jev",
		FailureThreshold: 3,
		SuccessThreshold: 1,
		BaseBackoff:      60 * time.Second,
		MaxBackoff:       10 * time.Minute,
	})

	return &Service{
		client:      client,
		store:       store,
		mon:         mon,
		breaker:     cb,
		batchSize:   batchSize,
		interval:    time.Duration(intervalSec) * time.Second,
		concurrency: concurrency,
		stopChan:    make(chan struct{}),
	}
}

// Start launches the continuous background evaluation ticker
func (s *Service) Start(ctx context.Context) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if s.mon != nil {
			fallbackInfo := "disabled"
			if s.client.fallbackEnabled {
				fallbackInfo = fmt.Sprintf("Cloudflare Clef (%s)", s.client.cloudflareModel)
			}
			s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Jev System One Evaluator started (Interval: %v, Batch: %d, Concurrency: %d, Fallback: %s)",
				s.interval, s.batchSize, s.concurrency, fallbackInfo))
		}

		// Initial evaluation tick after 5 seconds
		select {
		case <-s.stopChan:
			return
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
			s.runCycle(ctx)
		}

		ticker := time.NewTicker(s.interval)
		defer ticker.Stop()

		for {
			select {
			case <-s.stopChan:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.runCycle(ctx)
			}
		}
	}()
}

// Stop gracefully shuts down the evaluator loop
func (s *Service) Stop() {
	close(s.stopChan)
	s.wg.Wait()
	if s.mon != nil {
		s.mon.Log(monitor.LogLevelInfo, "Jev System One Evaluator stopped.")
	}
}

func (s *Service) runCycle(ctx context.Context) {
	// Guard: check circuit breaker before attempting calls
	if !s.breaker.Allow() {
		if time.Since(s.lastOpenLog) >= 2*time.Minute {
			s.lastOpenLog = time.Now()
			if s.mon != nil {
				if s.client.fallbackEnabled {
					s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("⚠️ [AIROUTER CIRCUIT OPEN] AIRouter primary Jev is unreachable (failures: %d). Evaluating via Cloudflare Clef fallback.",
						s.breaker.ConsecutiveFailures()))
				} else {
					s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("⚠️ [AIROUTER CIRCUIT OPEN] AIRouter is unreachable (failures: %d). Backing off evaluation until %s.",
						s.breaker.ConsecutiveFailures(), s.breaker.NextRetry().Format("15:04:05 MST")))
				}
			}
		}
		if !s.client.fallbackEnabled {
			return
		}
	}

	evalCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()

	// If in Half-Open probe state, evaluate just 1 item to test connectivity
	batchLimit := s.batchSize
	if s.breaker.State() == breaker.StateHalfOpen {
		batchLimit = 1
		if s.mon != nil {
			s.mon.Log(monitor.LogLevelInfo, "⚡ [AIROUTER HALF-OPEN] Probing AIRouter with single article probe...")
		}
	}

	processed, passed, dropped, err := s.EvaluateBatch(evalCtx, batchLimit)
	if err != nil {
		if s.mon != nil {
			s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Jev cycle error: %v", err))
		}
		return
	}

	if processed > 0 && s.mon != nil {
		s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Jev Evaluated %d articles: %d passed prefilter, %d dropped (inverted drop gate)", processed, passed, dropped))
	}
}

// EvaluateBatch pulls up to limit un-evaluated articles and runs them through Jev System One (or Cloudflare Clef fallback)
func (s *Service) EvaluateBatch(ctx context.Context, limit int) (int, int, int, error) {
	if !s.breaker.Allow() && !s.client.fallbackEnabled {
		return 0, 0, 0, fmt.Errorf("circuit breaker OPEN: %s backing off until %s", s.breaker.Name(), s.breaker.NextRetry())
	}

	if limit <= 0 {
		limit = s.batchSize
	}

	articles, err := s.store.GetUnevaluatedArticles(ctx, limit)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("failed fetching un-evaluated articles: %w", err)
	}

	if len(articles) == 0 {
		return 0, 0, 0, nil
	}

	type evalOutcome struct {
		result *FilterResult
		err    error
	}

	resultsChan := make(chan evalOutcome, len(articles))
	sem := make(chan struct{}, s.concurrency)
	var wg sync.WaitGroup

	for _, art := range articles {
		wg.Add(1)
		go func(targetArt *db.ArticleRecord) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			evalRes, evalErr := EvaluateArticle(ctx, s.client, targetArt)
			resultsChan <- evalOutcome{result: evalRes, err: evalErr}
		}(art)
	}

	wg.Wait()
	close(resultsChan)

	processed := 0
	passed := 0
	dropped := 0
	var firstErr error
	successCount := 0

	for outcome := range resultsChan {
		if outcome.err != nil {
			if firstErr == nil {
				firstErr = outcome.err
			}
			if s.mon != nil {
				s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Jev evaluation error for article: %v", outcome.err))
			}
			continue
		}

		res := outcome.result
		rec := &db.JevArticleEvaluation{
			ArticleID:                res.ArticleID,
			SignalRole:               res.SignalRole,
			DetectedArchetype:        res.DetectedArchetype,
			AudienceInterestScore:    res.AudienceInterestScore,
			AudienceInterestPct:      res.AudienceInterestPct,
			StoryGravity:             res.StoryGravity,
			HasClaimVsRealityTension: res.HasClaimVsRealityTension,
			PassedPrefilter:          res.PassedPrefilter,
			DropReason:               res.DropReason,
			EvaluatedAt:              res.EvaluatedAt,
		}

		if err := s.store.UpsertJevEvaluation(ctx, rec); err != nil {
			if s.mon != nil {
				s.mon.Log(monitor.LogLevelError, fmt.Sprintf("Failed persisting Jev evaluation for %s: %v", res.ArticleID, err))
			}
			continue
		}

		processed++
		successCount++
		if res.PassedPrefilter {
			passed++
		} else {
			dropped++
		}
	}

	if firstErr != nil && successCount == 0 {
		s.breaker.RecordFailure(firstErr)
		return 0, 0, 0, firstErr
	}

	if successCount > 0 {
		s.breaker.RecordSuccess()
	}

	return processed, passed, dropped, nil
}
