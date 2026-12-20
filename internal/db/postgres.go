package db

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"manger-ampere/internal/monitor"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(ctx context.Context, connString string) (*PostgresStore, error) {
	cfg, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return nil, fmt.Errorf("invalid postgres connection string: %w", err)
	}

	cfg.MaxConns = 30
	cfg.MinConns = 5
	cfg.MaxConnIdleTime = 5 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create postgres pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("failed to ping postgres: %w", err)
	}

	store := &PostgresStore{pool: pool}
	if err := store.EnsureSchema(ctx); err != nil {
		return nil, fmt.Errorf("failed to ensure database schema: %w", err)
	}

	return store, nil
}

func (p *PostgresStore) Close() error {
	p.pool.Close()
	return nil
}

// EnsureSchema applies idempotent schema migrations, vector upgrades (3072d), and intelligence pipeline tables
func (p *PostgresStore) EnsureSchema(ctx context.Context) error {
	// 1. Ensure required PostgreSQL extensions
	_, _ = p.pool.Exec(ctx, `
		CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
		CREATE EXTENSION IF NOT EXISTS vector;
	`)

	// 2. Apply master intelligence pipeline schema
	migrationDDL := `

		CREATE INDEX IF NOT EXISTS idx_articles_extracted ON articles (extracted_at DESC);
		CREATE INDEX IF NOT EXISTS idx_articles_vertical_extracted ON articles (vertical, extracted_at DESC);
		CREATE INDEX IF NOT EXISTS idx_comments_extracted ON comments (extracted_at DESC);

		CREATE OR REPLACE VIEW clean_articles AS 
		SELECT * FROM articles;

		CREATE TABLE IF NOT EXISTS jev_article_evaluations (
			article_id TEXT PRIMARY KEY REFERENCES articles(id) ON DELETE CASCADE,
			signal_role VARCHAR(32) NOT NULL,
			detected_archetype VARCHAR(64) NOT NULL,
			audience_interest_score DOUBLE PRECISION NOT NULL DEFAULT 0.0,
			audience_interest_pct DOUBLE PRECISION NOT NULL DEFAULT 0.0,
			story_gravity DOUBLE PRECISION NOT NULL DEFAULT 0.0,
			has_claim_vs_reality_tension DOUBLE PRECISION NOT NULL DEFAULT 0.0,
			passed_prefilter BOOLEAN NOT NULL DEFAULT FALSE,
			drop_reason TEXT,
			raw_response JSONB DEFAULT '{}'::jsonb,
			evaluated_at TIMESTAMPTZ DEFAULT NOW()
		);

		CREATE INDEX IF NOT EXISTS idx_jev_eval_passed ON jev_article_evaluations (passed_prefilter, evaluated_at DESC);
		CREATE INDEX IF NOT EXISTS idx_jev_eval_role_gravity ON jev_article_evaluations (signal_role, story_gravity DESC);
		CREATE INDEX IF NOT EXISTS idx_jev_eval_archetype ON jev_article_evaluations (detected_archetype);

		CREATE TABLE IF NOT EXISTS article_embeddings (
			article_id TEXT PRIMARY KEY REFERENCES articles(id) ON DELETE CASCADE,
			embedding vector(3072) NOT NULL,
			model VARCHAR(64) NOT NULL DEFAULT 'gemini-embedding-2',
			payload_hash VARCHAR(128),
			created_at TIMESTAMPTZ DEFAULT NOW()
		);

		CREATE INDEX IF NOT EXISTS idx_article_embeddings_created ON article_embeddings (created_at DESC);

		CREATE TABLE IF NOT EXISTS staged_dossiers (
			id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
			cluster_id TEXT NOT NULL UNIQUE,
			seed_article_id TEXT REFERENCES articles(id) ON DELETE SET NULL,
			canonical_headline TEXT NOT NULL,
			vertical VARCHAR(32) NOT NULL,
			detected_archetype VARCHAR(64) NOT NULL,
			heat_score DOUBLE PRECISION NOT NULL DEFAULT 0.0,
			audience_interest_pct DOUBLE PRECISION NOT NULL DEFAULT 0.0,
			max_interest DOUBLE PRECISION NOT NULL DEFAULT 0.0,
			avg_interest DOUBLE PRECISION NOT NULL DEFAULT 0.0,
			article_count INT NOT NULL DEFAULT 1,
			comment_count INT NOT NULL DEFAULT 0,
			member_article_ids TEXT[] NOT NULL DEFAULT '{}',
			member_records JSONB NOT NULL DEFAULT '[]'::jsonb,
			hydrated_comments JSONB NOT NULL DEFAULT '[]'::jsonb,
			status VARCHAR(32) NOT NULL DEFAULT 'STAGED',
			created_at TIMESTAMPTZ DEFAULT NOW(),
			updated_at TIMESTAMPTZ DEFAULT NOW()
		);

		CREATE INDEX IF NOT EXISTS idx_staged_dossiers_vertical_heat ON staged_dossiers (vertical, heat_score DESC);
		CREATE INDEX IF NOT EXISTS idx_staged_dossiers_status ON staged_dossiers (status, created_at DESC);

		CREATE TABLE IF NOT EXISTS story_lifecycle_tracking (
			id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
			cluster_id TEXT NOT NULL UNIQUE,
			anchor_article_id TEXT REFERENCES articles(id) ON DELETE CASCADE,
			canonical_headline TEXT NOT NULL,
			vertical VARCHAR(32) NOT NULL,
			initial_gravity DOUBLE PRECISION NOT NULL DEFAULT 0.0,
			peak_heat_score DOUBLE PRECISION NOT NULL DEFAULT 0.0,
			first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			last_activity_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			total_articles_absorbed INT NOT NULL DEFAULT 1,
			total_comments_absorbed INT NOT NULL DEFAULT 0,
			weekly_synthesis_eligible BOOLEAN NOT NULL DEFAULT FALSE,
			monthly_synthesis_eligible BOOLEAN NOT NULL DEFAULT FALSE,
			linked_cluster_ids TEXT[] NOT NULL DEFAULT '{}',
			last_synthesized_at TIMESTAMPTZ,
			metadata JSONB DEFAULT '{}'::jsonb,
			created_at TIMESTAMPTZ DEFAULT NOW(),
			updated_at TIMESTAMPTZ DEFAULT NOW()
		);

		ALTER TABLE staged_dossiers ADD COLUMN IF NOT EXISTS is_linked BOOLEAN NOT NULL DEFAULT FALSE;
		ALTER TABLE staged_dossiers ADD COLUMN IF NOT EXISTS parent_cluster_id TEXT;
		ALTER TABLE staged_dossiers ADD COLUMN IF NOT EXISTS parent_canonical_headline TEXT;
		ALTER TABLE staged_dossiers ADD COLUMN IF NOT EXISTS external_origin_date TIMESTAMPTZ;
		ALTER TABLE staged_dossiers ADD COLUMN IF NOT EXISTS active_card_id TEXT;
		ALTER TABLE staged_dossiers ADD COLUMN IF NOT EXISTS lifecycle_horizon VARCHAR(32) NOT NULL DEFAULT 'breaking';
		ALTER TABLE staged_dossiers ADD COLUMN IF NOT EXISTS stage_sequence INT NOT NULL DEFAULT 0;
		ALTER TABLE staged_dossiers ADD COLUMN IF NOT EXISTS needs_re_synthesis BOOLEAN NOT NULL DEFAULT FALSE;

		CREATE INDEX IF NOT EXISTS idx_staged_dossiers_is_linked ON staged_dossiers (is_linked, updated_at DESC);
		CREATE INDEX IF NOT EXISTS idx_staged_dossiers_parent_cluster ON staged_dossiers (parent_cluster_id) WHERE parent_cluster_id IS NOT NULL;

		ALTER TABLE story_lifecycle_tracking ADD COLUMN IF NOT EXISTS linked_cluster_ids TEXT[] NOT NULL DEFAULT '{}';
		ALTER TABLE story_lifecycle_tracking ADD COLUMN IF NOT EXISTS story_id TEXT;
		ALTER TABLE story_lifecycle_tracking ADD COLUMN IF NOT EXISTS has_breaking_card BOOLEAN NOT NULL DEFAULT FALSE;
		ALTER TABLE story_lifecycle_tracking ADD COLUMN IF NOT EXISTS breaking_card_id TEXT;
		ALTER TABLE story_lifecycle_tracking ADD COLUMN IF NOT EXISTS breaking_synthesized_at TIMESTAMPTZ;
		ALTER TABLE story_lifecycle_tracking ADD COLUMN IF NOT EXISTS has_week1_card BOOLEAN NOT NULL DEFAULT FALSE;
		ALTER TABLE story_lifecycle_tracking ADD COLUMN IF NOT EXISTS week1_card_id TEXT;
		ALTER TABLE story_lifecycle_tracking ADD COLUMN IF NOT EXISTS week1_synthesized_at TIMESTAMPTZ;
		ALTER TABLE story_lifecycle_tracking ADD COLUMN IF NOT EXISTS has_month1_card BOOLEAN NOT NULL DEFAULT FALSE;
		ALTER TABLE story_lifecycle_tracking ADD COLUMN IF NOT EXISTS month1_card_id TEXT;
		ALTER TABLE story_lifecycle_tracking ADD COLUMN IF NOT EXISTS month1_synthesized_at TIMESTAMPTZ;
		ALTER TABLE story_lifecycle_tracking ADD COLUMN IF NOT EXISTS is_final_outcome BOOLEAN NOT NULL DEFAULT FALSE;

		CREATE INDEX IF NOT EXISTS idx_lifecycle_cluster ON story_lifecycle_tracking (cluster_id);
		CREATE INDEX IF NOT EXISTS idx_lifecycle_story_id ON story_lifecycle_tracking (story_id);
		CREATE INDEX IF NOT EXISTS idx_lifecycle_eligible ON story_lifecycle_tracking (weekly_synthesis_eligible, monthly_synthesis_eligible, last_activity_at DESC);
		CREATE INDEX IF NOT EXISTS idx_lifecycle_uncovered_breaking ON story_lifecycle_tracking (has_breaking_card, peak_heat_score DESC);

		CREATE TABLE IF NOT EXISTS intelligence_cards (
			id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
			card_id TEXT NOT NULL UNIQUE,
			story_id TEXT NOT NULL,
			cluster_id TEXT NOT NULL REFERENCES staged_dossiers(cluster_id) ON DELETE CASCADE,
			lifecycle_horizon VARCHAR(32) NOT NULL DEFAULT 'breaking',
			stage_sequence INT NOT NULL DEFAULT 0,
			is_final_outcome BOOLEAN NOT NULL DEFAULT FALSE,
			canonical_headline TEXT NOT NULL,
			polished_headline TEXT NOT NULL,
			vertical VARCHAR(32) NOT NULL,
			archetype VARCHAR(64) NOT NULL,
			category VARCHAR(64) NOT NULL,
			lead_author TEXT,
			lead_url TEXT,
			total_cluster_items INT NOT NULL DEFAULT 1,
			total_cluster_comments INT NOT NULL DEFAULT 0,
			rank INT DEFAULT 1,
			cultural_heat_score DOUBLE PRECISION NOT NULL DEFAULT 0.0,
			audience_interest_pct INT NOT NULL DEFAULT 0,
			consensus_delta VARCHAR(64) NOT NULL DEFAULT 'divided_backlash',
			mode_1_quick_read JSONB NOT NULL,
			mode_2_deep_analytical_dossier JSONB NOT NULL,
			frontend_serving_metrics JSONB NOT NULL,
			run_id TEXT,
			status VARCHAR(32) NOT NULL DEFAULT 'SYNTHESIZED',
			synthesized_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			published_at TIMESTAMPTZ,
			created_at TIMESTAMPTZ DEFAULT NOW(),
			updated_at TIMESTAMPTZ DEFAULT NOW()
		);

		CREATE INDEX IF NOT EXISTS idx_cards_story_id ON intelligence_cards (story_id, stage_sequence);
		CREATE INDEX IF NOT EXISTS idx_cards_cluster_id ON intelligence_cards (cluster_id);
		CREATE INDEX IF NOT EXISTS idx_cards_lifecycle ON intelligence_cards (lifecycle_horizon, status);
		CREATE INDEX IF NOT EXISTS idx_cards_run_id ON intelligence_cards (run_id) WHERE run_id IS NOT NULL;
		CREATE INDEX IF NOT EXISTS idx_cards_status ON intelligence_cards (status, created_at DESC);

		-- Migrate legacy content/entertainments vertical rows to entertainment
		UPDATE articles
		SET vertical = 'entertainment'
		WHERE vertical = 'content' OR vertical = 'entertainments';

		UPDATE staged_dossiers
		SET vertical = 'entertainment'
		WHERE vertical = 'content' OR vertical = 'entertainments';

		UPDATE sources
		SET vertical = 'entertainment'
		WHERE vertical = 'content' OR vertical = 'entertainments';

		UPDATE scrape_queue
		SET vertical = 'entertainment'
		WHERE vertical = 'content' OR vertical = 'entertainments';

		-- Migrate legacy multi-vertical rows (e.g. ai,software, ai,startup) to strict single fields based on JEV archetypes and title semantics
		UPDATE staged_dossiers
		SET vertical = 'startup'
		WHERE vertical LIKE '%,%'
		  AND detected_archetype IN ('fundraise_milestone', 'startup_pivot', 'shutdown_or_failure', 'acquisition', 'founder_pushback');

		UPDATE staged_dossiers
		SET vertical = 'software'
		WHERE vertical LIKE '%,%'
		  AND detected_archetype IN ('framework_release', 'outage_postmortem', 'security_vulnerability', 'developer_experience', 'tech_debt_backlash', 'outage_or_vulnerability');

		UPDATE staged_dossiers
		SET vertical = 'entertainment'
		WHERE vertical LIKE '%,%'
		  AND detected_archetype IN ('box_office_milestone', 'streaming_pricing_hike', 'production_standoff_or_strike', 'ip_licensing_war', 'executive_turnover', 'show_cancellation_backlash', 'theatrical_window_shortening', 'studio_consolidation');

		UPDATE staged_dossiers
		SET vertical = 'ai'
		WHERE vertical LIKE '%,%'
		  AND detected_archetype IN ('frontier_model_launch', 'inference_efficiency', 'hardware_silicon', 'talent_exodus_or_drama', 'regulatory_or_copyright', 'benchmark_overfitting');

		UPDATE staged_dossiers
		SET vertical = 'ai'
		WHERE vertical LIKE '%,%'
		  AND canonical_headline ~* '(gpt-[0-9]|llm|openai|claude|gemini|chatgpt|deepseek|mistral|llama|copilot|agentic|\\mai\\b)';

		UPDATE staged_dossiers
		SET vertical = 'startup'
		WHERE vertical LIKE '%,%'
		  AND canonical_headline ~* '(\\$1b|\\$[0-9]|arr|annualized revenue|funding|seed round|series [a-c]|valuation|y combinator|startup|founder)';

		UPDATE staged_dossiers
		SET vertical = 'entertainment'
		WHERE vertical LIKE '%,%'
		  AND canonical_headline ~* '(box office|trailer|grand theft auto|gta vi|gta 6|nintendo|playstation|xbox|steam launch|movie|film|netflix|disney|hbo|game informer)';

		UPDATE staged_dossiers
		SET vertical = CASE
		  WHEN vertical LIKE '%software%' THEN 'software'
		  WHEN vertical LIKE '%startup%' THEN 'startup'
		  WHEN vertical LIKE '%entertainment%' THEN 'entertainment'
		  ELSE 'ai'
		END
		WHERE vertical LIKE '%,%';

		UPDATE articles a
		SET vertical = CASE
		  WHEN j.detected_archetype IN ('fundraise_milestone', 'startup_pivot', 'shutdown_or_failure', 'acquisition', 'founder_pushback') THEN 'startup'
		  WHEN j.detected_archetype IN ('framework_release', 'outage_postmortem', 'security_vulnerability', 'developer_experience', 'tech_debt_backlash', 'outage_or_vulnerability') THEN 'software'
		  WHEN j.detected_archetype IN ('box_office_milestone', 'streaming_pricing_hike', 'production_standoff_or_strike', 'ip_licensing_war', 'executive_turnover', 'show_cancellation_backlash', 'theatrical_window_shortening', 'studio_consolidation') THEN 'entertainment'
		  WHEN j.detected_archetype IN ('frontier_model_launch', 'inference_efficiency', 'hardware_silicon', 'talent_exodus_or_drama', 'regulatory_or_copyright', 'benchmark_overfitting') THEN 'ai'
		  ELSE NULL
		END
		FROM jev_article_evaluations j
		WHERE a.id = j.article_id
		  AND a.vertical LIKE '%,%'
		  AND j.detected_archetype IN (
		    'fundraise_milestone', 'startup_pivot', 'shutdown_or_failure', 'acquisition', 'founder_pushback',
		    'framework_release', 'outage_postmortem', 'security_vulnerability', 'developer_experience', 'tech_debt_backlash', 'outage_or_vulnerability',
		    'box_office_milestone', 'streaming_pricing_hike', 'production_standoff_or_strike', 'ip_licensing_war', 'executive_turnover', 'show_cancellation_backlash', 'theatrical_window_shortening', 'studio_consolidation',
		    'frontier_model_launch', 'inference_efficiency', 'hardware_silicon', 'talent_exodus_or_drama', 'regulatory_or_copyright', 'benchmark_overfitting'
		  );

		UPDATE articles
		SET vertical = 'ai'
		WHERE vertical LIKE '%,%'
		  AND title ~* '(gpt-[0-9]|llm|openai|claude|gemini|chatgpt|deepseek|mistral|llama|copilot|agentic|\\mai\\b)';

		UPDATE articles
		SET vertical = 'startup'
		WHERE vertical LIKE '%,%'
		  AND title ~* '(\\$1b|\\$[0-9]|arr|annualized revenue|funding|seed round|series [a-c]|valuation|y combinator|startup|founder)';

		UPDATE articles
		SET vertical = 'entertainment'
		WHERE vertical LIKE '%,%'
		  AND title ~* '(box office|trailer|grand theft auto|gta vi|gta 6|nintendo|playstation|xbox|steam launch|movie|film|netflix|disney|hbo|game informer)';

		UPDATE articles
		SET vertical = CASE
		  WHEN vertical LIKE '%software%' THEN 'software'
		  WHEN vertical LIKE '%startup%' THEN 'startup'
		  WHEN vertical LIKE '%entertainment%' THEN 'entertainment'
		  ELSE 'ai'
		END
		WHERE vertical LIKE '%,%';
	`
	_, err := p.pool.Exec(ctx, migrationDDL)
	return err
}

// ReconcileStartupQueue ensures no in-flight tasks are orphaned after a CI/CD deployment or restart
func (p *PostgresStore) ReconcileStartupQueue(ctx context.Context) error {
	query := `
		UPDATE scrape_queue 
		SET status = 'READY', leased_to_node_id = NULL, lease_expires_at = NULL 
		WHERE status = 'LEASED';

		UPDATE scrape_queue
		SET status = 'READY', cooldown_until = NULL
		WHERE status = 'COOLDOWN' AND (cooldown_until IS NULL OR cooldown_until <= NOW());

		UPDATE articles a
		SET vertical = s.vertical
		FROM sources s
		WHERE (a.vertical = '' OR a.vertical IS NULL)
		  AND a.source_code = s.source_code
		  AND (a.url ILIKE '%' || s.target || '%' OR s.target ILIKE '%' || a.source_code || '%');

		UPDATE articles a
		SET vertical = s.vertical
		FROM sources s
		WHERE (a.vertical = '' OR a.vertical IS NULL)
		  AND a.source_code = s.source_code;

		UPDATE articles
		SET vertical = 'tech'
		WHERE vertical = '' OR vertical IS NULL;

		-- Migrate legacy content/entertainments vertical rows to entertainment
		UPDATE articles
		SET vertical = 'entertainment'
		WHERE vertical = 'content' OR vertical = 'entertainments';

		UPDATE staged_dossiers
		SET vertical = 'entertainment'
		WHERE vertical = 'content' OR vertical = 'entertainments';

		UPDATE sources
		SET vertical = 'entertainment'
		WHERE vertical = 'content' OR vertical = 'entertainments';

		UPDATE scrape_queue
		SET vertical = 'entertainment'
		WHERE vertical = 'content' OR vertical = 'entertainments';
	`
	_, err := p.pool.Exec(ctx, query)
	return err
}

// SyncSources applies atomic diff from sources.json, preserving watermarks and historical state
func (p *PostgresStore) SyncSources(ctx context.Context, sources []Source) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	upsertQuery := `
		INSERT INTO sources (source_code, vertical, target, name, check_interval_seconds, rate_delay_ms, priority, is_active)
		VALUES ($1, $2, $3, $4, $5, $6, $7, TRUE)
		ON CONFLICT (source_code, target) DO UPDATE SET
			vertical = EXCLUDED.vertical,
			name = EXCLUDED.name,
			check_interval_seconds = EXCLUDED.check_interval_seconds,
			rate_delay_ms = EXCLUDED.rate_delay_ms,
			priority = EXCLUDED.priority,
			is_active = TRUE,
			updated_at = NOW();
	`

	for _, s := range sources {
		_, err := tx.Exec(ctx, upsertQuery,
			s.SourceCode, s.Vertical, s.Target, s.Name,
			s.CheckIntervalSeconds, s.RateDelayMs, s.Priority,
		)
		if err != nil {
			return fmt.Errorf("failed to upsert source %s/%s: %w", s.SourceCode, s.Target, err)
		}
	}

	return tx.Commit(ctx)
}

func (p *PostgresStore) GetActiveSources(ctx context.Context) ([]Source, error) {
	query := `
		SELECT id, source_code, vertical, target, name, check_interval_seconds, rate_delay_ms, priority,
		       COALESCE(last_seen_id, ''), since_timestamp, COALESCE(etag, ''), COALESCE(last_modified, ''),
		       last_scraped_at, is_active
		FROM sources
		WHERE is_active = TRUE;
	`
	rows, err := p.pool.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []Source
	for rows.Next() {
		var s Source
		err := rows.Scan(
			&s.ID, &s.SourceCode, &s.Vertical, &s.Target, &s.Name,
			&s.CheckIntervalSeconds, &s.RateDelayMs, &s.Priority,
			&s.LastSeenID, &s.SinceTimestamp, &s.ETag, &s.LastModified,
			&s.LastScrapedAt, &s.IsActive,
		)
		if err != nil {
			return nil, err
		}
		list = append(list, s)
	}
	return list, rows.Err()
}

// EnqueueDueSources injects ready tasks for sources whose check interval has arrived, avoiding queue duplicates.
// Note: twitter_x sources are excluded from direct bulk enqueueing because Manager performs an
// FxTwitter pre-flight lifetime tweet count check before deciding whether to enqueue them.
func (p *PostgresStore) EnqueueDueSources(ctx context.Context) (int, error) {
	query := `
		WITH due_sources AS (
			SELECT s.id, s.source_code, s.vertical, s.target, s.rate_delay_ms, s.priority
			FROM sources s
			WHERE s.is_active = TRUE
			  AND s.source_code != 'twitter_x'
			  AND (s.last_scraped_at IS NULL OR s.last_scraped_at + (s.check_interval_seconds * INTERVAL '1 second') <= NOW())
			  AND NOT EXISTS (
				  SELECT 1 FROM scrape_queue q
				  WHERE q.source_id = s.id AND q.status IN ('READY', 'LEASED')
			  )
		)
		INSERT INTO scrape_queue (source_id, source_code, vertical, target, rate_delay_ms, priority, max_items)
		SELECT id, source_code, vertical, target, rate_delay_ms, priority, 15
		FROM due_sources;
	`
	tag, err := p.pool.Exec(ctx, query)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

// GetDueTwitterSources retrieves active twitter_x sources whose check interval has arrived and are not currently queued
func (p *PostgresStore) GetDueTwitterSources(ctx context.Context) ([]Source, error) {
	query := `
		SELECT s.id, s.source_code, s.vertical, s.target, s.name, s.check_interval_seconds, s.rate_delay_ms, s.priority,
		       COALESCE(s.last_seen_id, ''), s.since_timestamp, COALESCE(etag, ''), COALESCE(last_modified, ''),
		       last_scraped_at, is_active
		FROM sources s
		WHERE s.is_active = TRUE
		  AND s.source_code = 'twitter_x'
		  AND (s.last_scraped_at IS NULL OR s.last_scraped_at + (s.check_interval_seconds * INTERVAL '1 second') <= NOW())
		  AND NOT EXISTS (
			  SELECT 1 FROM scrape_queue q
			  WHERE q.source_id = s.id AND q.status IN ('READY', 'LEASED')
		  );
	`
	rows, err := p.pool.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []Source
	for rows.Next() {
		var s Source
		err := rows.Scan(
			&s.ID, &s.SourceCode, &s.Vertical, &s.Target, &s.Name,
			&s.CheckIntervalSeconds, &s.RateDelayMs, &s.Priority,
			&s.LastSeenID, &s.SinceTimestamp, &s.ETag, &s.LastModified,
			&s.LastScrapedAt, &s.IsActive,
		)
		if err != nil {
			return nil, err
		}
		list = append(list, s)
	}
	return list, rows.Err()
}

// TouchSource advances a source's last_scraped_at and optionally updates since_timestamp without queue injection
func (p *PostgresStore) TouchSource(ctx context.Context, sourceID int, sinceTimestamp int64) error {
	query := `
		UPDATE sources
		SET last_scraped_at = NOW(),
		    since_timestamp = CASE WHEN $2 > 0 THEN $2 ELSE since_timestamp END,
		    updated_at = NOW()
		WHERE id = $1;
	`
	_, err := p.pool.Exec(ctx, query, sourceID, sinceTimestamp)
	return err
}

// EnqueueSource inserts a specific verified source into scrape_queue if not already queued
func (p *PostgresStore) EnqueueSource(ctx context.Context, s Source) error {
	query := `
		INSERT INTO scrape_queue (source_id, source_code, vertical, target, rate_delay_ms, priority, max_items)
		SELECT $1, $2, $3, $4, $5, $6, 15
		WHERE NOT EXISTS (
			SELECT 1 FROM scrape_queue
			WHERE source_id = $1 AND status IN ('READY', 'LEASED')
		);
	`
	rateDelay := s.RateDelayMs
	if rateDelay <= 0 {
		rateDelay = 1500
	}
	priority := s.Priority
	if priority <= 0 {
		priority = 5
	}
	_, err := p.pool.Exec(ctx, query, s.ID, s.SourceCode, s.Vertical, s.Target, rateDelay, priority)
	return err
}

// EnqueueAdaptiveSources fills the queue with Tier-1 fast sources if the queue is starved or workers are idle
func (p *PostgresStore) EnqueueAdaptiveSources(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 4
	}
	query := `
		WITH due_fast_sources AS (
			SELECT s.id, s.source_code, s.vertical, s.target, s.rate_delay_ms, 4 as priority
			FROM sources s
			WHERE s.is_active = TRUE
			  AND s.source_code IN ('rss', 'atom', 'generic_rss', 'html', 'hacker_news')
			  AND (s.last_scraped_at IS NULL OR s.last_scraped_at + INTERVAL '4 minutes' <= NOW())
			  AND NOT EXISTS (
				  SELECT 1 FROM scrape_queue q
				  WHERE q.source_id = s.id AND q.status IN ('READY', 'LEASED')
			  )
			ORDER BY s.last_scraped_at ASC NULLS FIRST
			LIMIT $1
		)
		INSERT INTO scrape_queue (source_id, source_code, vertical, target, rate_delay_ms, priority, max_items)
		SELECT id, source_code, vertical, target, rate_delay_ms, priority, 15
		FROM due_fast_sources;
	`
	tag, err := p.pool.Exec(ctx, query, limit)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

// EnqueueDynamicTask injects a dynamic discoverability search task
func (p *PostgresStore) EnqueueDynamicTask(ctx context.Context, sourceCode, vertical, target string, priority, maxItems, rateDelayMs int) error {
	if priority <= 0 {
		priority = 6
	}
	if maxItems <= 0 {
		maxItems = 10
	}
	if rateDelayMs <= 0 {
		rateDelayMs = 1500
	}

	query := `
		INSERT INTO scrape_queue (source_code, vertical, target, max_items, rate_delay_ms, priority, status)
		SELECT $1::text, $2::text, $3::text, $4::int, $5::int, $6::int, 'READY'
		WHERE NOT EXISTS (
			SELECT 1 FROM scrape_queue
			WHERE source_code = $1 AND target = $3 AND (
				status IN ('READY', 'LEASED')
				OR (status = 'COMPLETED' AND completed_at > NOW() - INTERVAL '1 hour')
			)
		);
	`
	_, err := p.pool.Exec(ctx, query, sourceCode, vertical, target, maxItems, rateDelayMs, priority)
	return err
}

// LeaseNextTask claims the next available ready task using FOR UPDATE SKIP LOCKED
func (p *PostgresStore) LeaseNextTask(ctx context.Context, nodeID string, ineligibleSources []string, leaseDuration time.Duration) (*QueueTask, error) {
	sourceFilter := ""
	args := []interface{}{nodeID, leaseDuration.Seconds()}
	if len(ineligibleSources) > 0 {
		sourceFilter = "AND NOT (q.source_code = ANY($3))"
		args = append(args, ineligibleSources)
	}

	query := fmt.Sprintf(`
		WITH next_task AS (
			SELECT q.id, s.last_seen_id, s.since_timestamp, s.etag, s.last_modified
			FROM scrape_queue q
			LEFT JOIN sources s ON s.id = q.source_id
			WHERE ((q.status = 'READY' AND (q.cooldown_until IS NULL OR q.cooldown_until <= NOW()))
			    OR (q.status = 'COOLDOWN' AND q.cooldown_until <= NOW()))
			  %s
			ORDER BY (
				CASE 
					WHEN q.vertical LIKE '%%%%ai%%%%' THEN 1.5
					WHEN q.vertical LIKE '%%%%software%%%%' THEN 1.2
					WHEN q.vertical LIKE '%%%%startup%%%%' THEN 1.0
					ELSE 0.8
				END * q.priority + (EXTRACT(EPOCH FROM (NOW() - q.created_at)) / 600.0)
			) DESC, q.created_at ASC
			LIMIT 1
			FOR UPDATE OF q SKIP LOCKED
		)
		UPDATE scrape_queue q
		SET status = 'LEASED',
		    leased_to_node_id = $1,
		    lease_expires_at = NOW() + ($2 * INTERVAL '1 second')
		FROM next_task
		WHERE q.id = next_task.id
		RETURNING q.id, COALESCE(q.source_id, 0), q.source_code, q.vertical, q.target, q.max_items,
		          q.rate_delay_ms, q.priority, q.status, q.leased_to_node_id, q.lease_expires_at,
		          q.retry_count, q.cooldown_until, q.created_at,
		          COALESCE(next_task.last_seen_id, ''), COALESCE(next_task.since_timestamp, 0),
		          COALESCE(next_task.etag, ''), COALESCE(next_task.last_modified, '');
	`, sourceFilter)

	var task QueueTask
	err := p.pool.QueryRow(ctx, query, args...).Scan(
		&task.ID, &task.SourceID, &task.SourceCode, &task.Vertical, &task.Target, &task.MaxItems,
		&task.RateDelayMs, &task.Priority, &task.Status, &task.LeasedToNodeID, &task.LeaseExpiresAt,
		&task.RetryCount, &task.CooldownUntil, &task.CreatedAt,
		&task.LastSeenID, &task.SinceTimestamp, &task.ETag, &task.LastModified,
	)
	if err == pgx.ErrNoRows {
		return nil, nil // No tasks ready
	}
	if err != nil {
		return nil, err
	}

	return &task, nil
}

// LeaseNextTwitterTask claims the next available ready twitter_x task using FOR UPDATE SKIP LOCKED
func (p *PostgresStore) LeaseNextTwitterTask(ctx context.Context, nodeID string, leaseDuration time.Duration) (*QueueTask, error) {
	query := `
		WITH next_task AS (
			SELECT q.id, s.last_seen_id, s.since_timestamp, s.etag, s.last_modified
			FROM scrape_queue q
			LEFT JOIN sources s ON s.id = q.source_id
			WHERE ((q.status = 'READY' AND (q.cooldown_until IS NULL OR q.cooldown_until <= NOW()))
			    OR (q.status = 'COOLDOWN' AND q.cooldown_until <= NOW()))
			  AND q.source_code = 'twitter_x'
			ORDER BY (
				CASE 
					WHEN q.vertical LIKE '%ai%' THEN 1.5
					WHEN q.vertical LIKE '%software%' THEN 1.2
					WHEN q.vertical LIKE '%startup%' THEN 1.0
					ELSE 0.8
				END * q.priority + (EXTRACT(EPOCH FROM (NOW() - q.created_at)) / 600.0)
			) DESC, q.created_at ASC
			LIMIT 1
			FOR UPDATE OF q SKIP LOCKED
		)
		UPDATE scrape_queue q
		SET status = 'LEASED',
		    leased_to_node_id = $1,
		    lease_expires_at = NOW() + ($2 * INTERVAL '1 second')
		FROM next_task
		WHERE q.id = next_task.id
		RETURNING q.id, COALESCE(q.source_id, 0), q.source_code, q.vertical, q.target, q.max_items,
		          q.rate_delay_ms, q.priority, q.status, q.leased_to_node_id, q.lease_expires_at,
		          q.retry_count, q.cooldown_until, q.created_at,
		          COALESCE(next_task.last_seen_id, ''), COALESCE(next_task.since_timestamp, 0),
		          COALESCE(next_task.etag, ''), COALESCE(next_task.last_modified, '');
	`

	var task QueueTask
	err := p.pool.QueryRow(ctx, query, nodeID, leaseDuration.Seconds()).Scan(
		&task.ID, &task.SourceID, &task.SourceCode, &task.Vertical, &task.Target, &task.MaxItems,
		&task.RateDelayMs, &task.Priority, &task.Status, &task.LeasedToNodeID, &task.LeaseExpiresAt,
		&task.RetryCount, &task.CooldownUntil, &task.CreatedAt,
		&task.LastSeenID, &task.SinceTimestamp, &task.ETag, &task.LastModified,
	)
	if err == pgx.ErrNoRows {
		return nil, nil // No tasks ready
	}
	if err != nil {
		return nil, err
	}

	return &task, nil
}

// CompleteTask marks a task completed and updates source watermarks
func (p *PostgresStore) CompleteTask(ctx context.Context, taskID uuid.UUID, sourceID int, wm SourceWatermark) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	// 1. Mark task completed and resolve source_id if not explicitly provided
	var resolvedSourceID int
	query := `
		UPDATE scrape_queue 
		SET status = 'COMPLETED', completed_at = NOW(), leased_to_node_id = NULL 
		WHERE id = $1
		RETURNING COALESCE(source_id, 0);
	`
	err = tx.QueryRow(ctx, query, taskID).Scan(&resolvedSourceID)
	if err != nil && err != pgx.ErrNoRows {
		return err
	}

	targetSrcID := sourceID
	if targetSrcID <= 0 {
		targetSrcID = resolvedSourceID
	}

	// 2. Update source watermarks if valid source exists
	if targetSrcID > 0 {
		updateSourceQuery := `
			UPDATE sources
			SET last_scraped_at = NOW(),
			    last_seen_id = CASE WHEN $2 <> '' THEN $2 ELSE last_seen_id END,
			    since_timestamp = CASE WHEN $3 > 0 THEN $3 ELSE since_timestamp END,
			    etag = CASE WHEN $4 <> '' THEN $4 ELSE etag END,
			    last_modified = CASE WHEN $5 <> '' THEN $5 ELSE last_modified END
			WHERE id = $1;
		`
		_, err = tx.Exec(ctx, updateSourceQuery, targetSrcID, wm.LastSeenID, wm.SinceTimestamp, wm.ETag, wm.LastModified)
		if err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

// CooldownTask sets a temporary hold on a task after a 429
func (p *PostgresStore) CooldownTask(ctx context.Context, taskID uuid.UUID, cooldownDuration time.Duration) error {
	query := `
		UPDATE scrape_queue
		SET status = 'COOLDOWN',
		    cooldown_until = NOW() + ($2 * INTERVAL '1 second'),
		    leased_to_node_id = NULL,
		    lease_expires_at = NULL
		WHERE id = $1;
	`
	_, err := p.pool.Exec(ctx, query, taskID, cooldownDuration.Seconds())
	return err
}

// RequeueUnfinished micro-batches uncompleted URLs into small digestible chunks (3-5 URLs)
func (p *PostgresStore) RequeueUnfinished(ctx context.Context, parentTask *QueueTask, uncompletedURLs []string) error {
	if len(uncompletedURLs) == 0 {
		return nil
	}

	// Micro-batch size: 3-5 URLs per task
	chunkSize := 4
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	for i := 0; i < len(uncompletedURLs); i += chunkSize {
		end := i + chunkSize
		if end > len(uncompletedURLs) {
			end = len(uncompletedURLs)
		}
		chunk := uncompletedURLs[i:end]
		joinedTarget := strings.Join(chunk, ",")

		query := `
			INSERT INTO scrape_queue (source_id, source_code, vertical, target, max_items, rate_delay_ms, priority, retry_count)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8);
		`
		var sourceIDParam interface{} = nil
		if parentTask.SourceID > 0 {
			sourceIDParam = parentTask.SourceID
		}

		_, err := tx.Exec(ctx, query,
			sourceIDParam, parentTask.SourceCode, parentTask.Vertical,
			joinedTarget, len(chunk), parentTask.RateDelayMs, parentTask.Priority, parentTask.RetryCount+1,
		)
		if err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

// ReapExpiredLeases resets tasks whose lease deadline has expired, or retires them to FAILED after 4 retries
func (p *PostgresStore) ReapExpiredLeases(ctx context.Context) (int, error) {
	// Revive expired cooldown tasks back to READY
	_, _ = p.pool.Exec(ctx, `UPDATE scrape_queue SET status = 'READY', cooldown_until = NULL WHERE status = 'COOLDOWN' AND cooldown_until <= NOW();`)

	query := `
		UPDATE scrape_queue
		SET status = CASE WHEN retry_count + 1 >= 4 THEN 'FAILED' ELSE 'READY' END,
		    leased_to_node_id = NULL, 
		    lease_expires_at = NULL, 
		    retry_count = retry_count + 1
		WHERE status = 'LEASED' AND lease_expires_at < NOW();
	`
	tag, err := p.pool.Exec(ctx, query)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

// PruneCompletedQueue deletes old completed queue records to keep table small
func (p *PostgresStore) PruneCompletedQueue(ctx context.Context, olderThan time.Duration) (int64, error) {
	query := `
		DELETE FROM scrape_queue
		WHERE status = 'COMPLETED' AND completed_at < NOW() - ($1 * INTERVAL '1 second');
	`
	tag, err := p.pool.Exec(ctx, query, olderThan.Seconds())
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// UpsertArticles writes extracted items and returns counts of net-new inserted vs existing updated items
func (p *PostgresStore) UpsertArticles(ctx context.Context, articles []*ArticleRecord) (newCount int, updatedCount int, err error) {
	if len(articles) == 0 {
		return 0, 0, nil
	}

	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback(ctx)

	query := `
		INSERT INTO articles (id, source_code, vertical, title, url, author, published_at, summary, content, score, comments_count, retweets_count, tags, metadata, extracted_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
		ON CONFLICT (id) DO UPDATE SET
			score = EXCLUDED.score,
			comments_count = EXCLUDED.comments_count,
			retweets_count = EXCLUDED.retweets_count,
			metadata = articles.metadata || EXCLUDED.metadata,
			content = CASE WHEN EXCLUDED.content <> '' THEN EXCLUDED.content ELSE articles.content END,
			summary = CASE WHEN EXCLUDED.summary <> '' THEN EXCLUDED.summary ELSE articles.summary END,
			title = CASE WHEN EXCLUDED.title <> '' THEN EXCLUDED.title ELSE articles.title END,
			extracted_at = EXCLUDED.extracted_at
		RETURNING (xmax = 0) AS is_inserted;
	`

	for _, a := range articles {
		var isInserted bool
		err := tx.QueryRow(ctx, query,
			a.ID, a.SourceCode, a.Vertical, a.Title, a.URL, a.Author,
			a.PublishedAt, a.Summary, a.Content, a.Score, a.CommentsCount,
			a.RetweetsCount, a.Tags, a.Metadata, a.ExtractedAt,
		).Scan(&isInserted)
		if err != nil {
			return 0, 0, fmt.Errorf("failed to upsert article %s: %w", a.ID, err)
		}
		if isInserted {
			newCount++
		} else {
			updatedCount++
		}
	}

	return newCount, updatedCount, tx.Commit(ctx)
}

func (p *PostgresStore) InsertComments(ctx context.Context, comments []*CommentRecord) error {
	if len(comments) == 0 {
		return nil
	}

	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	query := `
		INSERT INTO comments (id, article_id, author, body, score, published_at, extracted_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (id) DO UPDATE SET
			score = EXCLUDED.score,
			body = CASE WHEN EXCLUDED.body <> '' THEN EXCLUDED.body ELSE comments.body END,
			extracted_at = EXCLUDED.extracted_at;
	`

	for _, c := range comments {
		_, err := tx.Exec(ctx, query, c.ID, c.ArticleID, c.Author, c.Body, c.Score, c.PublishedAt, c.ExtractedAt)
		if err != nil {
			return fmt.Errorf("failed to insert comment %s: %w", c.ID, err)
		}
	}

	return tx.Commit(ctx)
}

// GetCommentsForArticles fetches top comments for given article IDs ranked by community score
func (p *PostgresStore) GetCommentsForArticles(ctx context.Context, articleIDs []string, limit int) ([]*CommentRecord, error) {
	if len(articleIDs) == 0 {
		return nil, nil
	}
	if limit <= 0 {
		limit = 50
	}
	query := `
		SELECT id, article_id, author, body, score, published_at, extracted_at
		FROM comments
		WHERE article_id = ANY($1)
		ORDER BY score DESC
		LIMIT $2;
	`
	rows, err := p.pool.Query(ctx, query, articleIDs, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []*CommentRecord
	for rows.Next() {
		var c CommentRecord
		err := rows.Scan(&c.ID, &c.ArticleID, &c.Author, &c.Body, &c.Score, &c.PublishedAt, &c.ExtractedAt)
		if err != nil {
			return nil, err
		}
		list = append(list, &c)
	}
	return list, rows.Err()
}

// UpsertJevEvaluation persists Phase 4 TypeSafe Jev System One evaluation results
func (p *PostgresStore) UpsertJevEvaluation(ctx context.Context, eval *JevArticleEvaluation) error {
	rawJSON, err := json.Marshal(eval.RawResponse)
	if err != nil {
		rawJSON = []byte("{}")
	}

	query := `
		INSERT INTO jev_article_evaluations (
			article_id, signal_role, detected_archetype, audience_interest_score,
			audience_interest_pct, story_gravity, has_claim_vs_reality_tension,
			passed_prefilter, drop_reason, raw_response, evaluated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
		ON CONFLICT (article_id) DO UPDATE SET
			signal_role = EXCLUDED.signal_role,
			detected_archetype = EXCLUDED.detected_archetype,
			audience_interest_score = EXCLUDED.audience_interest_score,
			audience_interest_pct = EXCLUDED.audience_interest_pct,
			story_gravity = EXCLUDED.story_gravity,
			has_claim_vs_reality_tension = EXCLUDED.has_claim_vs_reality_tension,
			passed_prefilter = EXCLUDED.passed_prefilter,
			drop_reason = EXCLUDED.drop_reason,
			raw_response = EXCLUDED.raw_response,
			evaluated_at = NOW();
	`
	_, err = p.pool.Exec(ctx, query,
		eval.ArticleID, eval.SignalRole, eval.DetectedArchetype, eval.AudienceInterestScore,
		eval.AudienceInterestPct, eval.StoryGravity, eval.HasClaimVsRealityTension,
		eval.PassedPrefilter, eval.DropReason, rawJSON,
	)
	return err
}

// GetUnevaluatedArticles returns articles that have not yet undergone Jev System One classification
func (p *PostgresStore) GetUnevaluatedArticles(ctx context.Context, limit int) ([]*ArticleRecord, error) {
	if limit <= 0 {
		limit = 50
	}
	query := `
		SELECT a.id, a.source_code, a.vertical, a.title, a.url, a.author,
		       a.published_at, a.summary, a.content, a.score, a.comments_count,
		       a.retweets_count, a.tags, a.metadata, a.extracted_at
		FROM articles a
		LEFT JOIN jev_article_evaluations j ON j.article_id = a.id
		WHERE j.article_id IS NULL
		ORDER BY a.extracted_at DESC
		LIMIT $1;
	`
	rows, err := p.pool.Query(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []*ArticleRecord
	for rows.Next() {
		var a ArticleRecord
		err := rows.Scan(
			&a.ID, &a.SourceCode, &a.Vertical, &a.Title, &a.URL, &a.Author,
			&a.PublishedAt, &a.Summary, &a.Content, &a.Score, &a.CommentsCount,
			&a.RetweetsCount, &a.Tags, &a.Metadata, &a.ExtractedAt,
		)
		if err != nil {
			return nil, err
		}
		list = append(list, &a)
	}
	return list, rows.Err()
}

// SaveArticleEmbedding stores a 3,072d vector into article_embeddings
func (p *PostgresStore) SaveArticleEmbedding(ctx context.Context, emb *ArticleEmbeddingRecord) error {
	vecStr := formatVector(emb.Embedding)
	queryEmb := `
		INSERT INTO article_embeddings (article_id, embedding, model, payload_hash, created_at)
		VALUES ($1, $2::vector, $3, $4, NOW())
		ON CONFLICT (article_id) DO UPDATE SET
			embedding = EXCLUDED.embedding,
			model = EXCLUDED.model,
			payload_hash = EXCLUDED.payload_hash,
			created_at = NOW();
	`
	_, err := p.pool.Exec(ctx, queryEmb, emb.ArticleID, vecStr, emb.Model, emb.PayloadHash)
	return err
}

// SaveArticleEmbeddingsBatch bulk stores 3,072d vectors into article_embeddings in a batch
func (p *PostgresStore) SaveArticleEmbeddingsBatch(ctx context.Context, embs []*ArticleEmbeddingRecord) error {
	if len(embs) == 0 {
		return nil
	}

	queryEmb := `
		INSERT INTO article_embeddings (article_id, embedding, model, payload_hash, created_at)
		VALUES ($1, $2::vector, $3, $4, NOW())
		ON CONFLICT (article_id) DO UPDATE SET
			embedding = EXCLUDED.embedding,
			model = EXCLUDED.model,
			payload_hash = EXCLUDED.payload_hash,
			created_at = NOW();
	`
	b := &pgx.Batch{}
	for _, emb := range embs {
		vecStr := formatVector(emb.Embedding)
		b.Queue(queryEmb, emb.ArticleID, vecStr, emb.Model, emb.PayloadHash)
	}

	br := p.pool.SendBatch(ctx, b)
	defer br.Close()

	for range embs {
		if _, err := br.Exec(); err != nil {
			return err
		}
	}

	return br.Close()
}

// GetUnembeddedQualifiedArticles returns items that passed the Jev pre-filter but lack 3072d embeddings, enriched with top comments
func (p *PostgresStore) GetUnembeddedQualifiedArticles(ctx context.Context, limit int) ([]*QualifiedArticleRecord, error) {
	if limit <= 0 {
		limit = 50
	}
	query := `
		SELECT a.id, a.source_code, a.vertical, a.title, a.url, a.author,
		       a.published_at, a.summary, a.content, a.score, a.comments_count,
		       a.retweets_count, a.tags, a.metadata, a.extracted_at,
		       j.signal_role, j.detected_archetype, j.story_gravity, j.has_claim_vs_reality_tension,
		       COALESCE(c.comments_summary, '') AS top_comments_summary
		FROM articles a
		JOIN jev_article_evaluations j ON j.article_id = a.id
		LEFT JOIN article_embeddings e ON e.article_id = a.id
		LEFT JOIN LATERAL (
			SELECT string_agg(sub.body, ' | ') AS comments_summary
			FROM (
				SELECT body FROM comments
				WHERE article_id = a.id AND body <> ''
				ORDER BY score DESC, extracted_at DESC
				LIMIT 3
			) sub
		) c ON true
		WHERE j.passed_prefilter = TRUE
		  AND e.article_id IS NULL
		ORDER BY a.extracted_at DESC
		LIMIT $1;
	`
	rows, err := p.pool.Query(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []*QualifiedArticleRecord
	for rows.Next() {
		var q QualifiedArticleRecord
		err := rows.Scan(
			&q.ID, &q.SourceCode, &q.Vertical, &q.Title, &q.URL, &q.Author,
			&q.PublishedAt, &q.Summary, &q.Content, &q.Score, &q.CommentsCount,
			&q.RetweetsCount, &q.Tags, &q.Metadata, &q.ExtractedAt,
			&q.SignalRole, &q.DetectedArchetype, &q.StoryGravity, &q.HasClaimVsRealityTension,
			&q.TopCommentsSummary,
		)
		if err != nil {
			return nil, err
		}
		list = append(list, &q)
	}
	return list, rows.Err()
}

// SaveStagedDossier upserts a clustered anchor story dossier ready for synthesis harness
func (p *PostgresStore) SaveStagedDossier(ctx context.Context, d *StagedDossierRecord) error {
	var seedID *string
	if d.SeedArticleID != "" {
		seedID = &d.SeedArticleID
	}
	var parentClusterID *string
	if d.ParentClusterID != "" {
		parentClusterID = &d.ParentClusterID
	}
	var parentHeadline *string
	if d.ParentCanonicalHeadline != "" {
		parentHeadline = &d.ParentCanonicalHeadline
	}
	horizon := d.LifecycleHorizon
	if horizon == "" {
		horizon = "breaking"
	}
	var activeCardID *string
	if d.ActiveCardID != "" {
		activeCardID = &d.ActiveCardID
	}
	query := `
		INSERT INTO staged_dossiers (
			cluster_id, seed_article_id, canonical_headline, vertical, detected_archetype,
			heat_score, audience_interest_pct, max_interest, avg_interest, article_count,
			comment_count, member_article_ids, member_records, hydrated_comments,
			compressed_context, compressed_at, status, is_linked, parent_cluster_id,
			parent_canonical_headline, external_origin_date, active_card_id,
			lifecycle_horizon, stage_sequence, needs_re_synthesis, created_at, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, NOW(), NOW())
		ON CONFLICT (cluster_id) DO UPDATE SET
			canonical_headline = EXCLUDED.canonical_headline,
			vertical = EXCLUDED.vertical,
			detected_archetype = EXCLUDED.detected_archetype,
			heat_score = EXCLUDED.heat_score,
			audience_interest_pct = EXCLUDED.audience_interest_pct,
			max_interest = EXCLUDED.max_interest,
			avg_interest = EXCLUDED.avg_interest,
			article_count = EXCLUDED.article_count,
			comment_count = EXCLUDED.comment_count,
			member_article_ids = EXCLUDED.member_article_ids,
			member_records = EXCLUDED.member_records,
			hydrated_comments = EXCLUDED.hydrated_comments,
			compressed_context = COALESCE(EXCLUDED.compressed_context, staged_dossiers.compressed_context),
			compressed_at = COALESCE(EXCLUDED.compressed_at, staged_dossiers.compressed_at),
			status = EXCLUDED.status,
			is_linked = EXCLUDED.is_linked,
			parent_cluster_id = COALESCE(EXCLUDED.parent_cluster_id, staged_dossiers.parent_cluster_id),
			parent_canonical_headline = COALESCE(EXCLUDED.parent_canonical_headline, staged_dossiers.parent_canonical_headline),
			external_origin_date = COALESCE(EXCLUDED.external_origin_date, staged_dossiers.external_origin_date),
			active_card_id = COALESCE(EXCLUDED.active_card_id, staged_dossiers.active_card_id),
			lifecycle_horizon = COALESCE(EXCLUDED.lifecycle_horizon, staged_dossiers.lifecycle_horizon),
			stage_sequence = COALESCE(EXCLUDED.stage_sequence, staged_dossiers.stage_sequence),
			needs_re_synthesis = EXCLUDED.needs_re_synthesis,
			updated_at = NOW();
	`
	_, err := p.pool.Exec(ctx, query,
		d.ClusterID, seedID, d.CanonicalHeadline, d.Vertical, d.DetectedArchetype,
		d.HeatScore, d.AudienceInterestPct, d.MaxInterest, d.AvgInterest, d.ArticleCount,
		d.CommentCount, d.MemberArticleIDs, d.MemberRecords, d.HydratedComments,
		d.CompressedContext, d.CompressedAt, d.Status, d.IsLinked, parentClusterID,
		parentHeadline, d.ExternalOriginDate, activeCardID, horizon, d.StageSequence, d.NeedsReSynthesis,
	)
	return err
}

// GetStagedDossiers retrieves staged dossiers filtered by vertical and status
func (p *PostgresStore) GetStagedDossiers(ctx context.Context, vertical, status string, limit int) ([]*StagedDossierRecord, error) {
	if limit <= 0 {
		limit = 20
	}
	query := `
		SELECT id, cluster_id, COALESCE(seed_article_id, ''), canonical_headline, vertical,
		       detected_archetype, heat_score, audience_interest_pct, max_interest,
		       avg_interest, article_count, comment_count, member_article_ids,
		       member_records, hydrated_comments, compressed_context, compressed_at,
		       status, is_linked, COALESCE(parent_cluster_id, ''), COALESCE(parent_canonical_headline, ''),
		       external_origin_date, COALESCE(active_card_id, ''), COALESCE(lifecycle_horizon, 'breaking'),
		       COALESCE(stage_sequence, 0), created_at, updated_at
		FROM staged_dossiers
		WHERE ($1 = '' OR vertical = $1)
		  AND ($2 = '' OR status = $2)
		ORDER BY heat_score DESC
		LIMIT $3;
	`
	rows, err := p.pool.Query(ctx, query, vertical, status, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []*StagedDossierRecord
	for rows.Next() {
		var d StagedDossierRecord
		var seedID string
		var parentClusterID, parentHeadline, cardID, horizon string
		var stageSeq int
		err := rows.Scan(
			&d.ID, &d.ClusterID, &seedID, &d.CanonicalHeadline, &d.Vertical,
			&d.DetectedArchetype, &d.HeatScore, &d.AudienceInterestPct, &d.MaxInterest,
			&d.AvgInterest, &d.ArticleCount, &d.CommentCount, &d.MemberArticleIDs,
			&d.MemberRecords, &d.HydratedComments, &d.CompressedContext, &d.CompressedAt,
			&d.Status, &d.IsLinked, &parentClusterID, &parentHeadline,
			&d.ExternalOriginDate, &cardID, &horizon, &stageSeq, &d.CreatedAt, &d.UpdatedAt,
		)
		if err != nil {
			return nil, err
		}
		d.SeedArticleID = seedID
		d.ParentClusterID = parentClusterID
		d.ParentCanonicalHeadline = parentHeadline
		d.ActiveCardID = cardID
		d.LifecycleHorizon = horizon
		d.StageSequence = stageSeq
		list = append(list, &d)
	}
	return list, rows.Err()
}

// GetDossiersPendingCompression finds dossiers in READY_TO_SYNTHESIZE where compressed_context IS NULL
func (p *PostgresStore) GetDossiersPendingCompression(ctx context.Context, limit int) ([]*StagedDossierRecord, error) {
	if limit <= 0 {
		limit = 10
	}
	query := `
		SELECT id, cluster_id, COALESCE(seed_article_id, ''), canonical_headline, vertical,
		       detected_archetype, heat_score, audience_interest_pct, max_interest,
		       avg_interest, article_count, comment_count, member_article_ids,
		       member_records, hydrated_comments, compressed_context, compressed_at,
		       status, is_linked, COALESCE(parent_cluster_id, ''), COALESCE(parent_canonical_headline, ''),
		       external_origin_date, COALESCE(active_card_id, ''), COALESCE(lifecycle_horizon, 'breaking'),
		       COALESCE(stage_sequence, 0), created_at, updated_at
		FROM staged_dossiers
		WHERE status = 'READY_TO_SYNTHESIZE'
		  AND compressed_context IS NULL
		ORDER BY heat_score DESC
		LIMIT $1;
	`
	rows, err := p.pool.Query(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []*StagedDossierRecord
	for rows.Next() {
		var d StagedDossierRecord
		var seedID string
		var parentClusterID, parentHeadline, cardID, horizon string
		var stageSeq int
		err := rows.Scan(
			&d.ID, &d.ClusterID, &seedID, &d.CanonicalHeadline, &d.Vertical,
			&d.DetectedArchetype, &d.HeatScore, &d.AudienceInterestPct, &d.MaxInterest,
			&d.AvgInterest, &d.ArticleCount, &d.CommentCount, &d.MemberArticleIDs,
			&d.MemberRecords, &d.HydratedComments, &d.CompressedContext, &d.CompressedAt,
			&d.Status, &d.IsLinked, &parentClusterID, &parentHeadline,
			&d.ExternalOriginDate, &cardID, &horizon, &stageSeq, &d.CreatedAt, &d.UpdatedAt,
		)
		if err != nil {
			return nil, err
		}
		d.SeedArticleID = seedID
		d.ParentClusterID = parentClusterID
		d.ParentCanonicalHeadline = parentHeadline
		d.ActiveCardID = cardID
		d.LifecycleHorizon = horizon
		d.StageSequence = stageSeq
		list = append(list, &d)
	}
	return list, rows.Err()
}

// SaveCompressedContext persists structured compressed debate points and sets compressed_at
func (p *PostgresStore) SaveCompressedContext(ctx context.Context, clusterID string, compressedContext []byte) error {
	query := `
		UPDATE staged_dossiers
		SET compressed_context = $2,
		    compressed_at = NOW(),
		    updated_at = NOW()
		WHERE cluster_id = $1;
	`
	_, err := p.pool.Exec(ctx, query, clusterID, compressedContext)
	return err
}

// GetDossiersPendingSynthesis finds dossiers ready to be synthesized into Dual-Mode Cards.
// Qualified if: (READY_TO_SYNTHESIZE with compressed_context present) OR (SYNTHESIZED with needs_re_synthesis = true).
func (p *PostgresStore) GetDossiersPendingSynthesis(ctx context.Context, limit int) ([]*StagedDossierRecord, error) {
	if limit <= 0 {
		limit = 10
	}
	query := `
		WITH prioritized AS (
			SELECT id, cluster_id, seed_article_id, canonical_headline, vertical,
			       detected_archetype, heat_score, audience_interest_pct, max_interest,
			       avg_interest, article_count, comment_count, member_article_ids,
			       member_records, hydrated_comments, compressed_context, compressed_at,
			       status, is_linked, parent_cluster_id, parent_canonical_headline,
			       external_origin_date, active_card_id, lifecycle_horizon,
			       stage_sequence, needs_re_synthesis, created_at, updated_at,
			       ROW_NUMBER() OVER(PARTITION BY vertical ORDER BY heat_score DESC, updated_at DESC) as rn
			FROM staged_dossiers
			WHERE (status = 'READY_TO_SYNTHESIZE' AND compressed_context IS NOT NULL)
			   OR (status = 'SYNTHESIZED' AND needs_re_synthesis = TRUE)
		)
		SELECT id, cluster_id, COALESCE(seed_article_id, ''), canonical_headline, vertical,
		       detected_archetype, heat_score, audience_interest_pct, max_interest,
		       avg_interest, article_count, comment_count, member_article_ids,
		       member_records, hydrated_comments, compressed_context, compressed_at,
		       status, is_linked, COALESCE(parent_cluster_id, ''), COALESCE(parent_canonical_headline, ''),
		       external_origin_date, COALESCE(active_card_id, ''), COALESCE(lifecycle_horizon, 'breaking'),
		       COALESCE(stage_sequence, 0), COALESCE(needs_re_synthesis, FALSE), created_at, updated_at
		FROM prioritized
		ORDER BY rn ASC, heat_score DESC
		LIMIT $1;
	`
	rows, err := p.pool.Query(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []*StagedDossierRecord
	for rows.Next() {
		var d StagedDossierRecord
		var seedID string
		var parentClusterID, parentHeadline, cardID, horizon string
		var stageSeq int
		err := rows.Scan(
			&d.ID, &d.ClusterID, &seedID, &d.CanonicalHeadline, &d.Vertical,
			&d.DetectedArchetype, &d.HeatScore, &d.AudienceInterestPct, &d.MaxInterest,
			&d.AvgInterest, &d.ArticleCount, &d.CommentCount, &d.MemberArticleIDs,
			&d.MemberRecords, &d.HydratedComments, &d.CompressedContext, &d.CompressedAt,
			&d.Status, &d.IsLinked, &parentClusterID, &parentHeadline,
			&d.ExternalOriginDate, &cardID, &horizon, &stageSeq, &d.NeedsReSynthesis, &d.CreatedAt, &d.UpdatedAt,
		)
		if err != nil {
			return nil, err
		}
		d.SeedArticleID = seedID
		d.ParentClusterID = parentClusterID
		d.ParentCanonicalHeadline = parentHeadline
		d.ActiveCardID = cardID
		d.LifecycleHorizon = horizon
		d.StageSequence = stageSeq
		list = append(list, &d)
	}
	return list, rows.Err()
}

// UpsertStoryLifecycle tracks story narratives for 1-week and 1-month memory retention
func (p *PostgresStore) UpsertStoryLifecycle(ctx context.Context, l *StoryLifecycleRecord) error {
	metaJSON, err := json.Marshal(l.Metadata)
	if err != nil {
		metaJSON = []byte("{}")
	}

	linkedIDs := l.LinkedClusterIDs
	if linkedIDs == nil {
		linkedIDs = []string{}
	}

	var storyID *string
	if l.StoryID != "" {
		storyID = &l.StoryID
	}
	var bID *string
	if l.BreakingCardID != "" {
		bID = &l.BreakingCardID
	}
	var wID *string
	if l.Week1CardID != "" {
		wID = &l.Week1CardID
	}
	var mID *string
	if l.Month1CardID != "" {
		mID = &l.Month1CardID
	}

	query := `
		INSERT INTO story_lifecycle_tracking (
			cluster_id, anchor_article_id, canonical_headline, vertical, initial_gravity,
			peak_heat_score, first_seen_at, last_activity_at, total_articles_absorbed,
			total_comments_absorbed, weekly_synthesis_eligible, monthly_synthesis_eligible,
			linked_cluster_ids, story_id, has_breaking_card, breaking_card_id,
			breaking_synthesized_at, has_week1_card, week1_card_id, week1_synthesized_at,
			has_month1_card, month1_card_id, month1_synthesized_at, is_final_outcome,
			metadata, created_at, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, NOW(), NOW(), $7, $8, $9, $10, COALESCE($11, '{}'::text[]),
		        $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, NOW(), NOW())
		ON CONFLICT (cluster_id) DO UPDATE SET
			peak_heat_score = GREATEST(story_lifecycle_tracking.peak_heat_score, EXCLUDED.peak_heat_score),
			last_activity_at = NOW(),
			total_articles_absorbed = EXCLUDED.total_articles_absorbed,
			total_comments_absorbed = EXCLUDED.total_comments_absorbed,
			weekly_synthesis_eligible = EXCLUDED.weekly_synthesis_eligible,
			monthly_synthesis_eligible = EXCLUDED.monthly_synthesis_eligible,
			linked_cluster_ids = array_cat(story_lifecycle_tracking.linked_cluster_ids, COALESCE(EXCLUDED.linked_cluster_ids, '{}'::text[])),
			story_id = COALESCE(EXCLUDED.story_id, story_lifecycle_tracking.story_id),
			has_breaking_card = EXCLUDED.has_breaking_card OR story_lifecycle_tracking.has_breaking_card,
			breaking_card_id = COALESCE(EXCLUDED.breaking_card_id, story_lifecycle_tracking.breaking_card_id),
			breaking_synthesized_at = COALESCE(EXCLUDED.breaking_synthesized_at, story_lifecycle_tracking.breaking_synthesized_at),
			has_week1_card = EXCLUDED.has_week1_card OR story_lifecycle_tracking.has_week1_card,
			week1_card_id = COALESCE(EXCLUDED.week1_card_id, story_lifecycle_tracking.week1_card_id),
			week1_synthesized_at = COALESCE(EXCLUDED.week1_synthesized_at, story_lifecycle_tracking.week1_synthesized_at),
			has_month1_card = EXCLUDED.has_month1_card OR story_lifecycle_tracking.has_month1_card,
			month1_card_id = COALESCE(EXCLUDED.month1_card_id, story_lifecycle_tracking.month1_card_id),
			month1_synthesized_at = COALESCE(EXCLUDED.month1_synthesized_at, story_lifecycle_tracking.month1_synthesized_at),
			is_final_outcome = EXCLUDED.is_final_outcome OR story_lifecycle_tracking.is_final_outcome,
			metadata = story_lifecycle_tracking.metadata || EXCLUDED.metadata,
			updated_at = NOW();
	`
	_, err = p.pool.Exec(ctx, query,
		l.ClusterID, l.AnchorArticleID, l.CanonicalHeadline, l.Vertical, l.InitialGravity,
		l.PeakHeatScore, l.TotalArticlesAbsorbed, l.TotalCommentsAbsorbed,
		l.WeeklySynthesisEligible, l.MonthlySynthesisEligible, linkedIDs,
		storyID, l.HasBreakingCard, bID, l.BreakingSynthesizedAt,
		l.HasWeek1Card, wID, l.Week1SynthesizedAt,
		l.HasMonth1Card, mID, l.Month1SynthesizedAt, l.IsFinalOutcome,
		metaJSON,
	)
	return err
}

// GetActiveClusters retrieves staged dossiers updated within windowHours that are not PUBLISHED or DROPPED
func (p *PostgresStore) GetActiveClusters(ctx context.Context, windowHours int) ([]*StagedDossierRecord, error) {
	if windowHours <= 0 {
		windowHours = 48
	}
	query := `
		SELECT id, cluster_id, COALESCE(seed_article_id, ''), canonical_headline, vertical,
		       detected_archetype, heat_score, audience_interest_pct, max_interest,
		       avg_interest, article_count, comment_count, member_article_ids,
		       member_records, hydrated_comments, compressed_context, compressed_at,
		       status, is_linked, COALESCE(parent_cluster_id, ''), COALESCE(parent_canonical_headline, ''),
		       external_origin_date, COALESCE(active_card_id, ''), COALESCE(lifecycle_horizon, 'breaking'),
		       COALESCE(stage_sequence, 0), created_at, updated_at
		FROM staged_dossiers
		WHERE updated_at >= NOW() - make_interval(hours => $1)
		  AND status NOT IN ('PUBLISHED', 'STALE_DROPPED')
		ORDER BY heat_score DESC;
	`
	rows, err := p.pool.Query(ctx, query, windowHours)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []*StagedDossierRecord
	for rows.Next() {
		var d StagedDossierRecord
		var seedID string
		var parentClusterID, parentHeadline, cardID, horizon string
		var stageSeq int
		err := rows.Scan(
			&d.ID, &d.ClusterID, &seedID, &d.CanonicalHeadline, &d.Vertical,
			&d.DetectedArchetype, &d.HeatScore, &d.AudienceInterestPct, &d.MaxInterest,
			&d.AvgInterest, &d.ArticleCount, &d.CommentCount, &d.MemberArticleIDs,
			&d.MemberRecords, &d.HydratedComments, &d.CompressedContext, &d.CompressedAt,
			&d.Status, &d.IsLinked, &parentClusterID, &parentHeadline,
			&d.ExternalOriginDate, &cardID, &horizon, &stageSeq, &d.CreatedAt, &d.UpdatedAt,
		)
		if err != nil {
			return nil, err
		}
		d.SeedArticleID = seedID
		d.ParentClusterID = parentClusterID
		d.ParentCanonicalHeadline = parentHeadline
		d.ActiveCardID = cardID
		d.LifecycleHorizon = horizon
		d.StageSequence = stageSeq
		list = append(list, &d)
	}
	return list, rows.Err()
}

// GetHistoricalLifecycles retrieves historical narratives from story_lifecycle_tracking
func (p *PostgresStore) GetHistoricalLifecycles(ctx context.Context, windowDays int) ([]*StoryLifecycleRecord, error) {
	if windowDays <= 0 {
		windowDays = 30
	}
	query := `
		SELECT id, cluster_id, COALESCE(anchor_article_id, ''), canonical_headline, vertical,
		       initial_gravity, peak_heat_score, first_seen_at, last_activity_at,
		       total_articles_absorbed, total_comments_absorbed,
		       weekly_synthesis_eligible, monthly_synthesis_eligible,
		       linked_cluster_ids, COALESCE(story_id, ''), has_breaking_card,
		       COALESCE(breaking_card_id, ''), breaking_synthesized_at,
		       has_week1_card, COALESCE(week1_card_id, ''), week1_synthesized_at,
		       has_month1_card, COALESCE(month1_card_id, ''), month1_synthesized_at,
		       is_final_outcome, COALESCE(metadata, '{}'::jsonb), created_at, updated_at
		FROM story_lifecycle_tracking
		WHERE first_seen_at >= NOW() - make_interval(days => $1)
		ORDER BY last_activity_at DESC;
	`
	rows, err := p.pool.Query(ctx, query, windowDays)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []*StoryLifecycleRecord
	for rows.Next() {
		var l StoryLifecycleRecord
		var anchorID, storyID, bID, wID, mID string
		var metaRaw []byte
		err := rows.Scan(
			&l.ID, &l.ClusterID, &anchorID, &l.CanonicalHeadline, &l.Vertical,
			&l.InitialGravity, &l.PeakHeatScore, &l.FirstSeenAt, &l.LastActivityAt,
			&l.TotalArticlesAbsorbed, &l.TotalCommentsAbsorbed,
			&l.WeeklySynthesisEligible, &l.MonthlySynthesisEligible,
			&l.LinkedClusterIDs, &storyID, &l.HasBreakingCard,
			&bID, &l.BreakingSynthesizedAt,
			&l.HasWeek1Card, &wID, &l.Week1SynthesizedAt,
			&l.HasMonth1Card, &mID, &l.Month1SynthesizedAt,
			&l.IsFinalOutcome, &metaRaw, &l.CreatedAt, &l.UpdatedAt,
		)
		if err != nil {
			return nil, err
		}
		l.AnchorArticleID = anchorID
		l.StoryID = storyID
		l.BreakingCardID = bID
		l.Week1CardID = wID
		l.Month1CardID = mID
		_ = json.Unmarshal(metaRaw, &l.Metadata)
		list = append(list, &l)
	}
	return list, rows.Err()
}

// LinkClusters appends a child cluster to parent's linked_cluster_ids
func (p *PostgresStore) LinkClusters(ctx context.Context, parentClusterID, childClusterID string) error {
	query := `
		UPDATE story_lifecycle_tracking
		SET linked_cluster_ids = array_append(
			array_remove(linked_cluster_ids, $2), $2
		),
		last_activity_at = NOW(),
		updated_at = NOW()
		WHERE cluster_id = $1;
	`
	_, err := p.pool.Exec(ctx, query, parentClusterID, childClusterID)
	return err
}

// GetClusterableArticles queries high-signal, embedded articles within the active window
func (p *PostgresStore) GetClusterableArticles(ctx context.Context, windowHours int) ([]*ClusterableArticleRecord, error) {
	if windowHours <= 0 {
		windowHours = 48
	}

	query := `
		SELECT 
			a.id, a.source_code, a.vertical, a.title, a.url, a.author, a.content, 
			a.score, a.comments_count, a.retweets_count, a.extracted_at,
			j.signal_role, j.detected_archetype, j.audience_interest_score, j.audience_interest_pct,
			j.story_gravity, j.has_claim_vs_reality_tension,
			COALESCE(c.top_comments, '') as top_comments_summary,
			COALESCE(a.metadata->>'tier', '') as source_tier,
			e.embedding::text
		FROM article_embeddings e
		JOIN articles a ON e.article_id = a.id
		JOIN jev_article_evaluations j ON a.id = j.article_id
		LEFT JOIN LATERAL (
			SELECT string_agg(author || ': ' || body, ' || ') AS top_comments
			FROM (
				SELECT author, body
				FROM comments
				WHERE article_id = a.id
				ORDER BY score DESC
				LIMIT 5
			) sub
		) c ON TRUE
		WHERE j.passed_prefilter = TRUE
		  AND (
		      (a.published_at IS NOT NULL AND a.published_at >= NOW() - make_interval(hours => $1))
		      OR (a.published_at IS NULL AND a.extracted_at >= NOW() - make_interval(hours => $1))
		  )
		ORDER BY COALESCE(a.published_at, a.extracted_at) DESC;
	`
	rows, err := p.pool.Query(ctx, query, windowHours)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []*ClusterableArticleRecord
	for rows.Next() {
		var r ClusterableArticleRecord
		var vecStr string
		err := rows.Scan(
			&r.ID, &r.SourceCode, &r.Vertical, &r.Title, &r.URL, &r.Author, &r.Content,
			&r.Score, &r.CommentsCount, &r.RetweetsCount, &r.ExtractedAt,
			&r.SignalRole, &r.DetectedArchetype, &r.AudienceInterestScore, &r.AudienceInterestPct,
			&r.StoryGravity, &r.HasClaimVsRealityTension,
			&r.TopCommentsSummary,
			&r.Tier,
			&vecStr,
		)
		if err != nil {
			return nil, err
		}
		r.Embedding = parseVector(vecStr)
		list = append(list, &r)
	}
	return list, rows.Err()
}

func parseVector(s string) []float32 {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "[")
	s = strings.TrimSuffix(s, "]")
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	res := make([]float32, len(parts))
	for i, p := range parts {
		f, _ := strconv.ParseFloat(strings.TrimSpace(p), 32)
		res[i] = float32(f)
	}
	return res
}

func (p *PostgresStore) GetStats(ctx context.Context) (monitor.DatabaseStats, error) {
	var stats monitor.DatabaseStats
	stats.ActiveConnections = int(p.pool.Stat().AcquiredConns())
	stats.MaxConnections = int(p.pool.Stat().MaxConns())

	row := p.pool.QueryRow(ctx, "SELECT COUNT(*) FROM articles;")
	_ = row.Scan(&stats.RawDataRows)

	row = p.pool.QueryRow(ctx, "SELECT COUNT(*) FROM article_embeddings;")
	_ = row.Scan(&stats.VectorRows)

	stats.UnvectorizedBacklog = stats.RawDataRows - stats.VectorRows
	return stats, nil
}

func (p *PostgresStore) GetQueueCounts(ctx context.Context) (pending, inProgress, failed int, err error) {
	row := p.pool.QueryRow(ctx, "SELECT COUNT(*) FROM scrape_queue WHERE status = 'READY';")
	_ = row.Scan(&pending)

	row = p.pool.QueryRow(ctx, "SELECT COUNT(*) FROM scrape_queue WHERE status = 'LEASED';")
	_ = row.Scan(&inProgress)

	row = p.pool.QueryRow(ctx, "SELECT COUNT(*) FROM scrape_queue WHERE status = 'FAILED';")
	_ = row.Scan(&failed)

	return pending, inProgress, failed, nil
}

// GetDetailedQueueCounts returns segregated pending counts (regular vs discoverability)
func (p *PostgresStore) GetDetailedQueueCounts(ctx context.Context) (regularPending, discoveryPending, inProgress, failed int, err error) {
	query := `
		SELECT 
			COALESCE(COUNT(*) FILTER (WHERE status = 'READY' AND source_id IS NOT NULL), 0) AS regular_pending,
			COALESCE(COUNT(*) FILTER (WHERE status = 'READY' AND source_id IS NULL), 0) AS discovery_pending,
			COALESCE(COUNT(*) FILTER (WHERE status = 'LEASED'), 0) AS in_progress,
			COALESCE(COUNT(*) FILTER (WHERE status = 'FAILED'), 0) AS failed
		FROM scrape_queue;
	`
	err = p.pool.QueryRow(ctx, query).Scan(&regularPending, &discoveryPending, &inProgress, &failed)
	return regularPending, discoveryPending, inProgress, failed, err
}

// GetTopQueueItems inspects the top ready queue items with dwell times
func (p *PostgresStore) GetTopQueueItems(ctx context.Context, limit int) ([]monitor.LiveQueueItem, error) {
	if limit <= 0 {
		limit = 10
	}
	query := `
		SELECT 
			id::text, 
			source_code, 
			target, 
			vertical, 
			priority, 
			(source_id IS NOT NULL) AS is_regular,
			COALESCE(EXTRACT(EPOCH FROM (NOW() - created_at)), 0) AS dwell_sec,
			created_at
		FROM scrape_queue
		WHERE status = 'READY'
		ORDER BY (
			CASE 
				WHEN vertical LIKE '%ai%' THEN 1.5
				WHEN vertical LIKE '%software%' THEN 1.2
				WHEN vertical LIKE '%startup%' THEN 1.0
				ELSE 0.8
			END * priority + (EXTRACT(EPOCH FROM (NOW() - created_at)) / 600.0)
		) DESC, created_at ASC
		LIMIT $1;
	`
	rows, err := p.pool.Query(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []monitor.LiveQueueItem
	for rows.Next() {
		var item monitor.LiveQueueItem
		if err := rows.Scan(
			&item.ID, &item.SourceCode, &item.Target, &item.Vertical,
			&item.Priority, &item.IsRegular, &item.DwellSec, &item.CreatedAt,
		); err != nil {
			return nil, err
		}
		item.DwellSec = math.Round(item.DwellSec*10) / 10
		items = append(items, item)
	}
	return items, nil
}

// GetColdCatalogStats gathers 55-second analytical aggregations without impacting hot path
func (p *PostgresStore) GetColdCatalogStats(ctx context.Context) (articlesByPlatform map[string]int64, tableSizes map[string]float64, twAccounts []monitor.TwitterAccountStats, err error) {
	articlesByPlatform = make(map[string]int64)
	tableSizes = make(map[string]float64)
	twAccounts = make([]monitor.TwitterAccountStats, 0)

	// 1. Articles by platform
	rows, err := p.pool.Query(ctx, `SELECT source_code, COUNT(*) FROM articles GROUP BY source_code;`)
	if err == nil {
		for rows.Next() {
			var src string
			var count int64
			if err := rows.Scan(&src, &count); err == nil {
				articlesByPlatform[src] = count
			}
		}
		rows.Close()
	}

	// 2. Table sizes in MB
	sizeQuery := `
		SELECT relname AS table_name,
		       ROUND((pg_total_relation_size(c.oid) / (1024.0 * 1024.0))::numeric, 2)::float8 AS size_mb
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE relkind = 'r' AND n.nspname = 'public';
	`
	sRows, err := p.pool.Query(ctx, sizeQuery)
	if err == nil {
		for sRows.Next() {
			var tbl string
			var size float64
			if err := sRows.Scan(&tbl, &size); err == nil {
				tableSizes[tbl] = size
			}
		}
		sRows.Close()
	}

	// 3. Twitter accounts status and freshness
	twQuery := `
		SELECT 
			COALESCE(metadata->>'handle', author, 'unknown') AS handle,
			COALESCE(author, 'Twitter') AS name,
			COUNT(*) AS total_tweets,
			COALESCE(MAX(published_at), NOW()) AS newest_post_at,
			COALESCE(EXTRACT(EPOCH FROM (NOW() - MAX(published_at))) / 3600.0, 0) AS hours_since_last_post,
			COALESCE(AVG(score), 0) AS avg_likes,
			COALESCE(AVG(retweets_count), 0) AS avg_retweets
		FROM articles
		WHERE source_code = 'twitter' OR source_code = 'x' OR url ILIKE '%twitter.com%' OR url ILIKE '%x.com%'
		GROUP BY handle, author
		ORDER BY total_tweets DESC
		LIMIT 15;
	`
	ttRows, err := p.pool.Query(ctx, twQuery)
	if err == nil {
		for ttRows.Next() {
			var a monitor.TwitterAccountStats
			if err := ttRows.Scan(
				&a.Handle, &a.Name, &a.TotalTweets, &a.NewestPostAt,
				&a.HoursSinceLastPost, &a.AvgLikes, &a.AvgRetweets,
			); err == nil {
				a.HoursSinceLastPost = math.Round(a.HoursSinceLastPost*10) / 10
				a.AvgLikes = math.Round(a.AvgLikes*10) / 10
				a.AvgRetweets = math.Round(a.AvgRetweets*10) / 10
				a.IsAlert = a.HoursSinceLastPost > 24.0
				twAccounts = append(twAccounts, a)
			}
		}
		ttRows.Close()
	}

	return articlesByPlatform, tableSizes, twAccounts, nil
}

// ResolveVertical discovers the appropriate category vertical for an extracted item
func (p *PostgresStore) ResolveVertical(ctx context.Context, taskID uuid.UUID, sourceCode, target string) string {
	var vertical string
	// 1. Check scrape_queue for this task
	err := p.pool.QueryRow(ctx, "SELECT vertical FROM scrape_queue WHERE id = $1;", taskID).Scan(&vertical)
	if err == nil && vertical != "" {
		return vertical
	}

	// 2. Check sources by source_code & target
	err = p.pool.QueryRow(ctx, "SELECT vertical FROM sources WHERE source_code = $1 AND target = $2 LIMIT 1;", sourceCode, target).Scan(&vertical)
	if err == nil && vertical != "" {
		return vertical
	}

	// 3. Fallback: partial target match
	err = p.pool.QueryRow(ctx, "SELECT vertical FROM sources WHERE source_code = $1 AND (target ILIKE '%' || $2 || '%' OR $2 ILIKE '%' || target || '%') LIMIT 1;", sourceCode, target).Scan(&vertical)
	if err == nil && vertical != "" {
		return vertical
	}

	// 4. Source code default
	err = p.pool.QueryRow(ctx, "SELECT vertical FROM sources WHERE source_code = $1 LIMIT 1;", sourceCode).Scan(&vertical)
	if err == nil && vertical != "" {
		return vertical
	}

	return "tech"
}

func formatVector(vec []float32) string {
	if len(vec) == 0 {
		return "[]"
	}
	var sb strings.Builder
	sb.Grow(len(vec) * 12)
	sb.WriteByte('[')
	for i, v := range vec {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(strconv.FormatFloat(float64(v), 'g', -1, 32))
	}
	sb.WriteByte(']')
	return sb.String()
}


// GetIntelligenceStats queries current clustering, incubation, and staging metrics from PostgreSQL
func (p *PostgresStore) GetIntelligenceStats(ctx context.Context) (monitor.IntelligenceStats, error) {
	var stats monitor.IntelligenceStats
	query := `
		SELECT 
			COUNT(*),
			COALESCE(COUNT(*) FILTER (WHERE status = 'STAGED'), 0),
			COALESCE(COUNT(*) FILTER (WHERE status = 'READY_TO_SYNTHESIZE'), 0),
			COALESCE(COUNT(*) FILTER (WHERE compressed_context IS NOT NULL), 0)
		FROM staged_dossiers;
	`
	_ = p.pool.QueryRow(ctx, query).Scan(
		&stats.TotalStagedDossiers,
		&stats.IncubatingClusters,
		&stats.ReadyToSynthesizeCount,
		&stats.CompressedDossiersCount,
	)

	_ = p.pool.QueryRow(ctx, "SELECT COUNT(*) FROM story_lifecycle_tracking;").Scan(&stats.StoryLifecyclesCount)
	return stats, nil
}

// GetArticlesByIDs fetches multiple article records by their primary IDs
func (p *PostgresStore) GetArticlesByIDs(ctx context.Context, ids []string) ([]*ArticleRecord, error) {
	if len(ids) == 0 {
		return []*ArticleRecord{}, nil
	}
	query := `
		SELECT id, source_code, vertical, title, url, author, published_at,
		       summary, content, score, comments_count, retweets_count, tags,
		       COALESCE(metadata, '{}'::jsonb), extracted_at
		FROM articles
		WHERE id = ANY($1);
	`
	rows, err := p.pool.Query(ctx, query, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []*ArticleRecord
	for rows.Next() {
		var a ArticleRecord
		var metaRaw []byte
		if err := rows.Scan(
			&a.ID, &a.SourceCode, &a.Vertical, &a.Title, &a.URL, &a.Author, &a.PublishedAt,
			&a.Summary, &a.Content, &a.Score, &a.CommentsCount, &a.RetweetsCount, &a.Tags,
			&metaRaw, &a.ExtractedAt,
		); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(metaRaw, &a.Metadata)
		list = append(list, &a)
	}
	return list, rows.Err()
}

// SaveIntelligenceCard stores a finalized Dual-Mode Intelligence Card and transitions dossier and lifecycle status
func (p *PostgresStore) SaveIntelligenceCard(ctx context.Context, c *IntelligenceCardRecord) error {
	query := `
		INSERT INTO intelligence_cards (
			card_id, story_id, cluster_id, lifecycle_horizon, stage_sequence,
			is_final_outcome, canonical_headline, polished_headline, vertical,
			archetype, category, lead_author, lead_url, total_cluster_items,
			total_cluster_comments, rank, cultural_heat_score, audience_interest_pct,
			consensus_delta, mode_1_quick_read, mode_2_deep_analytical_dossier,
			frontend_serving_metrics, run_id, status, synthesized_at, published_at,
			created_at, updated_at
		)
		VALUES (
			$1, $2, $3, $4, $5,
			$6, $7, $8, $9,
			$10, $11, $12, $13, $14,
			$15, $16, $17, $18,
			$19, $20, $21,
			$22, $23, $24, $25, $26,
			NOW(), NOW()
		)
		ON CONFLICT (card_id) DO UPDATE SET
			canonical_headline = EXCLUDED.canonical_headline,
			polished_headline = EXCLUDED.polished_headline,
			vertical = EXCLUDED.vertical,
			archetype = EXCLUDED.archetype,
			category = EXCLUDED.category,
			lead_author = EXCLUDED.lead_author,
			lead_url = EXCLUDED.lead_url,
			total_cluster_items = EXCLUDED.total_cluster_items,
			total_cluster_comments = EXCLUDED.total_cluster_comments,
			rank = EXCLUDED.rank,
			cultural_heat_score = EXCLUDED.cultural_heat_score,
			audience_interest_pct = EXCLUDED.audience_interest_pct,
			consensus_delta = EXCLUDED.consensus_delta,
			mode_1_quick_read = EXCLUDED.mode_1_quick_read,
			mode_2_deep_analytical_dossier = EXCLUDED.mode_2_deep_analytical_dossier,
			frontend_serving_metrics = EXCLUDED.frontend_serving_metrics,
			run_id = COALESCE(EXCLUDED.run_id, intelligence_cards.run_id),
			status = EXCLUDED.status,
			synthesized_at = EXCLUDED.synthesized_at,
			published_at = COALESCE(EXCLUDED.published_at, intelligence_cards.published_at),
			updated_at = NOW();
	`
	_, err := p.pool.Exec(ctx, query,
		c.CardID, c.StoryID, c.ClusterID, c.LifecycleHorizon, c.StageSequence,
		c.IsFinalOutcome, c.CanonicalHeadline, c.PolishedHeadline, c.Vertical,
		c.Archetype, c.Category, c.LeadAuthor, c.LeadURL, c.TotalClusterItems,
		c.TotalClusterComments, c.Rank, c.CulturalHeatScore, c.AudienceInterestPct,
		c.ConsensusDelta, c.Mode1QuickRead, c.Mode2DeepDossier,
		c.FrontendServingMetrics, c.RunID, c.Status, c.SynthesizedAt, c.PublishedAt,
	)
	if err != nil {
		return err
	}

	// Update staged_dossiers status and pointers
	updateDossier := `
		UPDATE staged_dossiers
		SET status = 'SYNTHESIZED',
		    active_card_id = $2,
		    lifecycle_horizon = $3,
		    stage_sequence = $4,
		    needs_re_synthesis = FALSE,
		    updated_at = NOW()
		WHERE cluster_id = $1;
	`
	_, _ = p.pool.Exec(ctx, updateDossier, c.ClusterID, c.CardID, c.LifecycleHorizon, c.StageSequence)

	// Update story_lifecycle_tracking stage flags to prevent duplicate coverage
	switch c.LifecycleHorizon {
	case "signal", "breaking":
		traceQuery := `
			UPDATE story_lifecycle_tracking
			SET story_id = $2,
			    has_breaking_card = TRUE,
			    breaking_card_id = $3,
			    breaking_synthesized_at = NOW(),
			    last_synthesized_at = NOW(),
			    is_final_outcome = $4,
			    updated_at = NOW()
			WHERE cluster_id = $1;
		`
		_, _ = p.pool.Exec(ctx, traceQuery, c.ClusterID, c.StoryID, c.CardID, c.IsFinalOutcome)
	case "ripple", "update1":
		traceQuery := `
			UPDATE story_lifecycle_tracking
			SET story_id = $2,
			    has_week1_card = TRUE,
			    week1_card_id = $3,
			    week1_synthesized_at = NOW(),
			    last_synthesized_at = NOW(),
			    is_final_outcome = $4,
			    updated_at = NOW()
			WHERE cluster_id = $1;
		`
		_, _ = p.pool.Exec(ctx, traceQuery, c.ClusterID, c.StoryID, c.CardID, c.IsFinalOutcome)
	case "impact", "update2":
		traceQuery := `
			UPDATE story_lifecycle_tracking
			SET story_id = $2,
			    has_month1_card = TRUE,
			    month1_card_id = $3,
			    month1_synthesized_at = NOW(),
			    last_synthesized_at = NOW(),
			    is_final_outcome = $4,
			    updated_at = NOW()
			WHERE cluster_id = $1;
		`
		_, _ = p.pool.Exec(ctx, traceQuery, c.ClusterID, c.StoryID, c.CardID, c.IsFinalOutcome)
	}

	return nil
}

// GetIntelligenceCard retrieves a card by its unique card_id
func (p *PostgresStore) GetIntelligenceCard(ctx context.Context, cardID string) (*IntelligenceCardRecord, error) {
	query := `
		SELECT id, card_id, story_id, cluster_id, lifecycle_horizon, stage_sequence,
		       is_final_outcome, canonical_headline, polished_headline, vertical,
		       archetype, category, COALESCE(lead_author, ''), COALESCE(lead_url, ''),
		       total_cluster_items, total_cluster_comments, rank, cultural_heat_score,
		       audience_interest_pct, consensus_delta, mode_1_quick_read,
		       mode_2_deep_analytical_dossier, frontend_serving_metrics,
		       COALESCE(run_id, ''), status, synthesized_at, published_at, created_at, updated_at
		FROM intelligence_cards
		WHERE card_id = $1;
	`
	var c IntelligenceCardRecord
	var leadAuthor, leadURL, runID string
	err := p.pool.QueryRow(ctx, query, cardID).Scan(
		&c.ID, &c.CardID, &c.StoryID, &c.ClusterID, &c.LifecycleHorizon, &c.StageSequence,
		&c.IsFinalOutcome, &c.CanonicalHeadline, &c.PolishedHeadline, &c.Vertical,
		&c.Archetype, &c.Category, &leadAuthor, &leadURL,
		&c.TotalClusterItems, &c.TotalClusterComments, &c.Rank, &c.CulturalHeatScore,
		&c.AudienceInterestPct, &c.ConsensusDelta, &c.Mode1QuickRead,
		&c.Mode2DeepDossier, &c.FrontendServingMetrics,
		&runID, &c.Status, &c.SynthesizedAt, &c.PublishedAt, &c.CreatedAt, &c.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	c.LeadAuthor = leadAuthor
	c.LeadURL = leadURL
	c.RunID = runID
	return &c, nil
}

// GetCardsByStoryID fetches all narrative progression cards for a story (breaking, update1, update2)
func (p *PostgresStore) GetCardsByStoryID(ctx context.Context, storyID string) ([]*IntelligenceCardRecord, error) {
	query := `
		SELECT id, card_id, story_id, cluster_id, lifecycle_horizon, stage_sequence,
		       is_final_outcome, canonical_headline, polished_headline, vertical,
		       archetype, category, COALESCE(lead_author, ''), COALESCE(lead_url, ''),
		       total_cluster_items, total_cluster_comments, rank, cultural_heat_score,
		       audience_interest_pct, consensus_delta, mode_1_quick_read,
		       mode_2_deep_analytical_dossier, frontend_serving_metrics,
		       COALESCE(run_id, ''), status, synthesized_at, published_at, created_at, updated_at
		FROM intelligence_cards
		WHERE story_id = $1
		ORDER BY stage_sequence ASC;
	`
	rows, err := p.pool.Query(ctx, query, storyID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []*IntelligenceCardRecord
	for rows.Next() {
		var c IntelligenceCardRecord
		var leadAuthor, leadURL, runID string
		err := rows.Scan(
			&c.ID, &c.CardID, &c.StoryID, &c.ClusterID, &c.LifecycleHorizon, &c.StageSequence,
			&c.IsFinalOutcome, &c.CanonicalHeadline, &c.PolishedHeadline, &c.Vertical,
			&c.Archetype, &c.Category, &leadAuthor, &leadURL,
			&c.TotalClusterItems, &c.TotalClusterComments, &c.Rank, &c.CulturalHeatScore,
			&c.AudienceInterestPct, &c.ConsensusDelta, &c.Mode1QuickRead,
			&c.Mode2DeepDossier, &c.FrontendServingMetrics,
			&runID, &c.Status, &c.SynthesizedAt, &c.PublishedAt, &c.CreatedAt, &c.UpdatedAt,
		)
	if err != nil {
			return nil, err
		}
		c.LeadAuthor = leadAuthor
		c.LeadURL = leadURL
		c.RunID = runID
		list = append(list, &c)
	}
	return list, rows.Err()
}

// GetUnpublishedCards returns cards ready to be dispatched to Cloudflare D1
func (p *PostgresStore) GetUnpublishedCards(ctx context.Context, limit int) ([]*IntelligenceCardRecord, error) {
	if limit <= 0 {
		limit = 20
	}
	query := `
		SELECT id, card_id, story_id, cluster_id, lifecycle_horizon, stage_sequence,
		       is_final_outcome, canonical_headline, polished_headline, vertical,
		       archetype, category, COALESCE(lead_author, ''), COALESCE(lead_url, ''),
		       total_cluster_items, total_cluster_comments, rank, cultural_heat_score,
		       audience_interest_pct, consensus_delta, mode_1_quick_read,
		       mode_2_deep_analytical_dossier, frontend_serving_metrics,
		       COALESCE(run_id, ''), status, synthesized_at, published_at, created_at, updated_at
		FROM intelligence_cards
		WHERE status = 'SYNTHESIZED'
		ORDER BY rank ASC, cultural_heat_score DESC
		LIMIT $1;
	`
	rows, err := p.pool.Query(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []*IntelligenceCardRecord
	for rows.Next() {
		var c IntelligenceCardRecord
		var leadAuthor, leadURL, runID string
		err := rows.Scan(
			&c.ID, &c.CardID, &c.StoryID, &c.ClusterID, &c.LifecycleHorizon, &c.StageSequence,
			&c.IsFinalOutcome, &c.CanonicalHeadline, &c.PolishedHeadline, &c.Vertical,
			&c.Archetype, &c.Category, &leadAuthor, &leadURL,
			&c.TotalClusterItems, &c.TotalClusterComments, &c.Rank, &c.CulturalHeatScore,
			&c.AudienceInterestPct, &c.ConsensusDelta, &c.Mode1QuickRead,
			&c.Mode2DeepDossier, &c.FrontendServingMetrics,
			&runID, &c.Status, &c.SynthesizedAt, &c.PublishedAt, &c.CreatedAt, &c.UpdatedAt,
		)
	if err != nil {
			return nil, err
		}
		c.LeadAuthor = leadAuthor
		c.LeadURL = leadURL
		c.RunID = runID
		list = append(list, &c)
	}
	return list, rows.Err()
}

// MarkCardsPublished marks cards as published and attaches the run_id
func (p *PostgresStore) MarkCardsPublished(ctx context.Context, cardIDs []string, runID string) error {
	if len(cardIDs) == 0 {
		return nil
	}
	query := `
		UPDATE intelligence_cards
		SET status = 'PUBLISHED',
		    run_id = $2,
		    published_at = NOW(),
		    updated_at = NOW()
		WHERE card_id = ANY($1);
	`
	_, err := p.pool.Exec(ctx, query, cardIDs, runID)
	if err != nil {
		return err
	}

	// Update staged_dossiers status to PUBLISHED
	updateDossier := `
		UPDATE staged_dossiers
		SET status = 'PUBLISHED',
		    updated_at = NOW()
		WHERE active_card_id = ANY($1);
	`
	_, _ = p.pool.Exec(ctx, updateDossier, cardIDs)
	return nil
}

// ExpireStaleUnpublishedCards marks cards where status = 'SYNTHESIZED', lifecycle_horizon = 'breaking',
// and synthesized_at < NOW() - maxAge as 'EXPIRED_STALE'.
func (p *PostgresStore) ExpireStaleUnpublishedCards(ctx context.Context, maxAge time.Duration) (int64, error) {
	if maxAge <= 0 {
		maxAge = 24 * time.Hour
	}
	seconds := int64(maxAge.Seconds())
	query := `
		WITH updated_cards AS (
			UPDATE intelligence_cards
			SET status = 'EXPIRED_STALE',
			    updated_at = NOW()
			WHERE status = 'SYNTHESIZED'
			  AND lifecycle_horizon IN ('breaking', 'signal')
			  AND synthesized_at < NOW() - make_interval(secs => $1)
			RETURNING card_id
		)
		UPDATE staged_dossiers
		SET status = 'EXPIRED_STALE',
		    updated_at = NOW()
		WHERE active_card_id IN (SELECT card_id FROM updated_cards);
	`
	tag, err := p.pool.Exec(ctx, query, seconds)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// GetEligibleRetrospectiveLifecycles queries historical stories eligible for week 1 or month 1 updates
func (p *PostgresStore) GetEligibleRetrospectiveLifecycles(ctx context.Context, horizon string) ([]*StoryLifecycleRecord, error) {
	var query string
	switch horizon {
	case "ripple", "update1":
		query = `
			SELECT id, cluster_id, COALESCE(anchor_article_id, ''), canonical_headline, vertical,
			       initial_gravity, peak_heat_score, first_seen_at, last_activity_at,
			       total_articles_absorbed, total_comments_absorbed,
			       weekly_synthesis_eligible, monthly_synthesis_eligible,
			       linked_cluster_ids, COALESCE(story_id, ''), has_breaking_card,
			       COALESCE(breaking_card_id, ''), breaking_synthesized_at,
			       has_week1_card, COALESCE(week1_card_id, ''), week1_synthesized_at,
			       has_month1_card, COALESCE(month1_card_id, ''), month1_synthesized_at,
			       is_final_outcome, COALESCE(metadata, '{}'::jsonb), created_at, updated_at
			FROM story_lifecycle_tracking
			WHERE has_breaking_card = TRUE
			  AND has_week1_card = FALSE
			  AND weekly_synthesis_eligible = TRUE
			  AND is_final_outcome = FALSE
			  AND first_seen_at <= NOW() - INTERVAL '7 days'
			  AND first_seen_at >= NOW() - INTERVAL '30 days'
			ORDER BY peak_heat_score DESC
			LIMIT 10;
		`
	case "impact", "update2":
		query = `
			SELECT id, cluster_id, COALESCE(anchor_article_id, ''), canonical_headline, vertical,
			       initial_gravity, peak_heat_score, first_seen_at, last_activity_at,
			       total_articles_absorbed, total_comments_absorbed,
			       weekly_synthesis_eligible, monthly_synthesis_eligible,
			       linked_cluster_ids, COALESCE(story_id, ''), has_breaking_card,
			       COALESCE(breaking_card_id, ''), breaking_synthesized_at,
			       has_week1_card, COALESCE(week1_card_id, ''), week1_synthesized_at,
			       has_month1_card, COALESCE(month1_card_id, ''), month1_synthesized_at,
			       is_final_outcome, COALESCE(metadata, '{}'::jsonb), created_at, updated_at
			FROM story_lifecycle_tracking
			WHERE has_month1_card = FALSE
			  AND monthly_synthesis_eligible = TRUE
			  AND is_final_outcome = FALSE
			  AND first_seen_at <= NOW() - INTERVAL '30 days'
			ORDER BY peak_heat_score DESC
			LIMIT 10;
		`
	default:
		return []*StoryLifecycleRecord{}, nil
	}

	rows, err := p.pool.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []*StoryLifecycleRecord
	for rows.Next() {
		var l StoryLifecycleRecord
		var anchorID, storyID, bID, wID, mID string
		var metaRaw []byte
		err := rows.Scan(
			&l.ID, &l.ClusterID, &anchorID, &l.CanonicalHeadline, &l.Vertical,
			&l.InitialGravity, &l.PeakHeatScore, &l.FirstSeenAt, &l.LastActivityAt,
			&l.TotalArticlesAbsorbed, &l.TotalCommentsAbsorbed,
			&l.WeeklySynthesisEligible, &l.MonthlySynthesisEligible,
			&l.LinkedClusterIDs, &storyID, &l.HasBreakingCard,
			&bID, &l.BreakingSynthesizedAt,
			&l.HasWeek1Card, &wID, &l.Week1SynthesizedAt,
			&l.HasMonth1Card, &mID, &l.Month1SynthesizedAt,
			&l.IsFinalOutcome, &metaRaw, &l.CreatedAt, &l.UpdatedAt,
		)
	if err != nil {
			return nil, err
		}
		l.AnchorArticleID = anchorID
		l.StoryID = storyID
		l.BreakingCardID = bID
		l.Week1CardID = wID
		l.Month1CardID = mID
		_ = json.Unmarshal(metaRaw, &l.Metadata)
		list = append(list, &l)
	}
	return list, rows.Err()
}


// GetClusterTelemetry returns complete cluster metrics, vertical breakdowns, and active/ready cluster lists
func (p *PostgresStore) GetClusterTelemetry(ctx context.Context) (*monitor.ClusterTelemetry, error) {
	ct := &monitor.ClusterTelemetry{
		ByVertical:            make(map[string]int),
		ReadyByVertical:       make(map[string]int),
		SynthesizedByVertical: make(map[string]int),
		ActiveClusters:        make([]monitor.ClusterSummaryItem, 0),
		ReadyToSynthesize:     make([]monitor.ClusterSummaryItem, 0),
		LastClusteringAt:      time.Now().UTC(),
	}

	// 1. Cluster counts grouped by vertical and status
	countsQuery := `
		SELECT vertical, status, count(*)
		FROM staged_dossiers
		GROUP BY vertical, status;
	`
	rows, err := p.pool.Query(ctx, countsQuery)
	if err == nil {
		for rows.Next() {
			var vert, status string
			var count int
			if err := rows.Scan(&vert, &status, &count); err == nil {
				ct.TotalClusters += count
				ct.ByVertical[vert] += count
				switch status {
				case "READY_TO_SYNTHESIZE":
					ct.TotalReady += count
					ct.ReadyByVertical[vert] += count
				case "STAGED":
					ct.TotalStaged += count
				case "SYNTHESIZED":
					ct.TotalSynthesized += count
					ct.SynthesizedByVertical[vert] += count
				}
			}
		}
		rows.Close()
	}

	// 2. Top 25 Active Clusters by Heat Score
	activeQuery := `
		SELECT cluster_id, canonical_headline, vertical, detected_archetype,
		       heat_score, audience_interest_pct, article_count, comment_count,
		       status, (compressed_context IS NOT NULL), updated_at
		FROM staged_dossiers
		ORDER BY heat_score DESC
		LIMIT 25;
	`
	aRows, err := p.pool.Query(ctx, activeQuery)
	if err == nil {
		for aRows.Next() {
			var item monitor.ClusterSummaryItem
			if err := aRows.Scan(
				&item.ClusterID, &item.CanonicalHeadline, &item.Vertical, &item.DetectedArchetype,
				&item.HeatScore, &item.AudienceInterestPct, &item.ArticleCount, &item.CommentCount,
				&item.Status, &item.HasCompressedContext, &item.UpdatedAt,
			); err == nil {
				ct.ActiveClusters = append(ct.ActiveClusters, item)
			}
		}
		aRows.Close()
	}

	// 3. Ready to Synthesize Clusters
	readyQuery := `
		SELECT cluster_id, canonical_headline, vertical, detected_archetype,
		       heat_score, audience_interest_pct, article_count, comment_count,
		       status, (compressed_context IS NOT NULL), updated_at
		FROM staged_dossiers
		WHERE (status = 'READY_TO_SYNTHESIZE' AND compressed_context IS NOT NULL)
		   OR (status = 'SYNTHESIZED' AND needs_re_synthesis = TRUE)
		ORDER BY heat_score DESC
		LIMIT 50;
	`
	rRows, err := p.pool.Query(ctx, readyQuery)
	if err == nil {
		for rRows.Next() {
			var item monitor.ClusterSummaryItem
			if err := rRows.Scan(
				&item.ClusterID, &item.CanonicalHeadline, &item.Vertical, &item.DetectedArchetype,
				&item.HeatScore, &item.AudienceInterestPct, &item.ArticleCount, &item.CommentCount,
				&item.Status, &item.HasCompressedContext, &item.UpdatedAt,
			); err == nil {
				ct.ReadyToSynthesize = append(ct.ReadyToSynthesize, item)
			}
		}
		rRows.Close()
	}

	return ct, nil
}
