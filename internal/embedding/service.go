package embedding

import (
	"context"
	"fmt"
	"sync"
	"time"

	"manger-ampere/internal/breaker"
	"manger-ampere/internal/db"
	"manger-ampere/internal/monitor"
)

type Service struct {
	client      *Client
	store       db.Store
	mon         *monitor.Client
	breaker     *breaker.CircuitBreaker
	batchSize   int
	interval    time.Duration
	stopChan    chan struct{}
	wg          sync.WaitGroup
	lastOpenLog time.Time
}

func NewService(cfg Config, store db.Store, mon *monitor.Client) *Service {
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = 25
	}
	intervalSec := cfg.IntervalSec
	if intervalSec <= 0 {
		intervalSec = 180 // 3 minutes default
	}

	client := NewClient(cfg.BaseURL, cfg.Token, cfg.Model, cfg.Dimensions, 45*time.Second)

	cb := breaker.New(breaker.Config{
		Name:             "airouter-embeddings",
		FailureThreshold: 3,
		SuccessThreshold: 1,
		BaseBackoff:      60 * time.Second,
		MaxBackoff:       10 * time.Minute,
	})

	return &Service{
		client:    client,
		store:     store,
		mon:       mon,
		breaker:   cb,
		batchSize: batchSize,
		interval:  time.Duration(intervalSec) * time.Second,
		stopChan:  make(chan struct{}),
	}
}

// Start launches the continuous background embedding ticker
func (s *Service) Start(ctx context.Context) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if s.mon != nil {
			s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("Dense Semantic Vectorizer started (Model: %s, Dims: %d, Batch: %d, Interval: %v)", s.client.model, s.client.dimensions, s.batchSize, s.interval))
		}

		// Initial evaluation tick after 10 seconds
		select {
		case <-s.stopChan:
			return
		case <-ctx.Done():
			return
		case <-time.After(10 * time.Second):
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

// Stop gracefully shuts down the embedding loop
func (s *Service) Stop() {
	close(s.stopChan)
	s.wg.Wait()
	if s.mon != nil {
		s.mon.Log(monitor.LogLevelInfo, "Dense Semantic Vectorizer stopped.")
	}
}

func (s *Service) runCycle(ctx context.Context) {
	if !s.breaker.Allow() {
		if time.Since(s.lastOpenLog) > 60*time.Second {
			if s.mon != nil {
				s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("⚠️ [CIRCUIT BREAKER OPEN] %s is backing off until %s. Pausing vector embeddings.", s.breaker.Name(), s.breaker.NextRetry().Format("15:04:05 MST")))
			}
			s.lastOpenLog = time.Now()
		}
		return
	}

	// Loop to catch up on backlog up to 4 batches per cycle (~100 articles)
	maxBatches := 4
	for b := 0; b < maxBatches; b++ {
		select {
		case <-ctx.Done():
			return
		case <-s.stopChan:
			return
		default:
		}

		evalCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
		processed, err := s.EmbedNextBatch(evalCtx, s.batchSize)
		cancel()

		if err != nil {
			if s.mon != nil {
				s.mon.Log(monitor.LogLevelWarn, fmt.Sprintf("Embedding cycle error: %v", err))
			}
			return
		}

		if processed < s.batchSize || s.breaker.State() != breaker.StateClosed {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// EmbedNextBatch queries up to limit qualified unembedded articles, creates 3072d vectors via AIRouter, and commits them
func (s *Service) EmbedNextBatch(ctx context.Context, limit int) (int, error) {
	if !s.breaker.Allow() {
		return 0, fmt.Errorf("circuit breaker OPEN: %s backing off until %s", s.breaker.Name(), s.breaker.NextRetry())
	}

	if limit <= 0 {
		limit = s.batchSize
	}

	articles, err := s.store.GetUnembeddedQualifiedArticles(ctx, limit)
	if err != nil {
		return 0, fmt.Errorf("failed fetching unembedded qualified articles: %w", err)
	}

	if len(articles) == 0 {
		return 0, nil
	}

	texts := make([]string, len(articles))
	hashes := make([]string, len(articles))
	for i, art := range articles {
		payload := BuildPayload(art)
		texts[i] = payload
		hashes[i] = ComputePayloadHash(payload)
	}

	vectors, err := s.client.EmbedBatch(ctx, texts)
	if err != nil {
		s.breaker.RecordFailure(err)
		return 0, fmt.Errorf("airouter embed batch failed: %w", err)
	}
	s.breaker.RecordSuccess()

	records := make([]*db.ArticleEmbeddingRecord, len(articles))
	for i, art := range articles {
		records[i] = &db.ArticleEmbeddingRecord{
			ArticleID:   art.ID,
			Embedding:   vectors[i],
			Model:       s.client.model,
			PayloadHash: hashes[i],
			CreatedAt:   time.Now(),
		}
	}

	if err := s.store.SaveArticleEmbeddingsBatch(ctx, records); err != nil {
		return 0, fmt.Errorf("failed saving article embeddings batch: %w", err)
	}

	if s.mon != nil {
		s.mon.Log(monitor.LogLevelInfo, fmt.Sprintf("✅ Embedded %d qualified articles (%s 3072d) saved to pgvector", len(records), s.client.model))
	}

	return len(records), nil
}
