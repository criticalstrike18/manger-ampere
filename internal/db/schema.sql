-- Enable uuid and vector extension for future embedding/RAG pipelines
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS vector;

-- 1. Tracked Sources Catalog
CREATE TABLE IF NOT EXISTS sources (\
    id SERIAL PRIMARY KEY,
    source_code VARCHAR(32) NOT NULL,
    vertical VARCHAR(32) NOT NULL,
    target TEXT NOT NULL,
    name TEXT NOT NULL,
    check_interval_seconds INT DEFAULT 3600,
    rate_delay_ms INT DEFAULT 1000,
    priority INT DEFAULT 5,
    last_seen_id TEXT,
    since_timestamp BIGINT DEFAULT 0,
    etag TEXT,
    last_modified TEXT,
    last_scraped_at TIMESTAMPTZ,
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    CONSTRAINT uq_source_target UNIQUE (source_code, target)
);

-- 2. PostgreSQL ACID Lease Queue (SKIP LOCKED, zero deadlocks)
CREATE TABLE IF NOT EXISTS scrape_queue (\
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    source_id INT REFERENCES sources(id) ON DELETE CASCADE,
    source_code VARCHAR(32) NOT NULL,
    vertical VARCHAR(32) NOT NULL,
    target TEXT NOT NULL,
    max_items INT DEFAULT 15,
    rate_delay_ms INT DEFAULT 1000,
    priority INT DEFAULT 5,
    status VARCHAR(20) DEFAULT 'READY',     -- 'READY', 'LEASED', 'COMPLETED', 'COOLDOWN', 'FAILED'
    leased_to_node_id TEXT,
    lease_expires_at TIMESTAMPTZ,
    retry_count INT DEFAULT 0,
    cooldown_until TIMESTAMPTZ,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_queue_ready ON scrape_queue (priority DESC, created_at ASC) 
WHERE status = 'READY';

-- 3. Raw Articles / Post Storage (with 3,072d pgvector column)
CREATE TABLE IF NOT EXISTS articles (\
    id TEXT PRIMARY KEY,
    source_code VARCHAR(32) NOT NULL,
    vertical VARCHAR(32) NOT NULL,
    title TEXT NOT NULL,
    url TEXT NOT NULL,
    author TEXT,
    published_at TIMESTAMPTZ,
    summary TEXT,
    content TEXT,
    score BIGINT DEFAULT 0,
    comments_count BIGINT DEFAULT 0,
    retweets_count BIGINT DEFAULT 0,
    tags TEXT[],
    metadata JSONB DEFAULT '{}'::jsonb,
    extracted_at TIMESTAMPTZ DEFAULT NOW(),
    embedding vector(3072)
);

CREATE INDEX IF NOT EXISTS idx_articles_url ON articles (url);
CREATE INDEX IF NOT EXISTS idx_articles_published ON articles (published_at DESC);
CREATE INDEX IF NOT EXISTS idx_articles_extracted ON articles (extracted_at DESC);
CREATE INDEX IF NOT EXISTS idx_articles_vertical_extracted ON articles (vertical, extracted_at DESC);

-- View: clean_articles alias for perpetual retention queries
CREATE OR REPLACE VIEW clean_articles AS 
SELECT * FROM articles;

-- 4. Nested Comments Table
CREATE TABLE IF NOT EXISTS comments (\
    id TEXT PRIMARY KEY,
    article_id TEXT REFERENCES articles(id) ON DELETE CASCADE,
    author TEXT,
    body TEXT NOT NULL,
    score BIGINT DEFAULT 0,
    published_at TIMESTAMPTZ,
    extracted_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_comments_article ON comments (article_id);
CREATE INDEX IF NOT EXISTS idx_comments_extracted ON comments (extracted_at DESC);

-- 5. TypeSafe Jev System One Article Evaluations (Phase 4 Pre-Filter)
CREATE TABLE IF NOT EXISTS jev_article_evaluations (\
    article_id TEXT PRIMARY KEY REFERENCES articles(id) ON DELETE CASCADE,
    signal_role VARCHAR(32) NOT NULL,              -- 'ground_truth_news', 'expert_insider_analysis', 'public_practitioner_reaction', 'discard_dead_noise'
    detected_archetype VARCHAR(64) NOT NULL,
    audience_interest_score DOUBLE PRECISION NOT NULL DEFAULT 0.0, -- 0.0 - 2.0
    audience_interest_pct DOUBLE PRECISION NOT NULL DEFAULT 0.0,   -- 0.0 - 100.0%
    story_gravity DOUBLE PRECISION NOT NULL DEFAULT 0.0,           -- 0.0 - 2.0
    has_claim_vs_reality_tension DOUBLE PRECISION NOT NULL DEFAULT 0.0, -- 0.0 - 1.0
    passed_prefilter BOOLEAN NOT NULL DEFAULT FALSE,
    drop_reason TEXT,                              -- 'discard_dead_noise', 'low_interest_gravity', 'zero_opinion_pr', or NULL/empty
    raw_response JSONB DEFAULT '{}'::jsonb,
    evaluated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_jev_eval_passed ON jev_article_evaluations (passed_prefilter, evaluated_at DESC);
CREATE INDEX IF NOT EXISTS idx_jev_eval_role_gravity ON jev_article_evaluations (signal_role, story_gravity DESC);
CREATE INDEX IF NOT EXISTS idx_jev_eval_archetype ON jev_article_evaluations (detected_archetype);

-- 6. Dedicated Dense Semantic Vector Embeddings (Phase 5: 3072d gemini-embedding-2)
CREATE TABLE IF NOT EXISTS article_embeddings (\
    article_id TEXT PRIMARY KEY REFERENCES articles(id) ON DELETE CASCADE,
    embedding vector(3072) NOT NULL,
    model VARCHAR(64) NOT NULL DEFAULT 'gemini-embedding-2',
    payload_hash VARCHAR(64),
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_article_embeddings_created ON article_embeddings (created_at DESC);

-- 7. Seeded Radial Anchor Clustered Staged Dossiers (Phase 6 & 7 / Harness Step 1)
CREATE TABLE IF NOT EXISTS staged_dossiers (\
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
    compressed_context JSONB DEFAULT NULL,
    compressed_at TIMESTAMPTZ DEFAULT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'STAGED', -- 'STAGED', 'IN_PROGRESS', 'READY_TO_SYNTHESIZE', 'SYNTHESIZED', 'PUBLISHED', 'FAILED'
    is_linked BOOLEAN NOT NULL DEFAULT FALSE,
    parent_cluster_id TEXT,
    parent_canonical_headline TEXT,
    external_origin_date TIMESTAMPTZ,
    active_card_id TEXT,
    lifecycle_horizon VARCHAR(32) NOT NULL DEFAULT 'breaking', -- 'breaking', 'update1', 'update2'
    stage_sequence INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_staged_dossiers_vertical_heat ON staged_dossiers (vertical, heat_score DESC);
CREATE INDEX IF NOT EXISTS idx_staged_dossiers_status ON staged_dossiers (status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_staged_dossiers_is_linked ON staged_dossiers (is_linked, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_staged_dossiers_parent_cluster ON staged_dossiers (parent_cluster_id) WHERE parent_cluster_id IS NOT NULL;

-- 8. Story Lifecycle Tracking (Section 5: 1-week and 1-month memory)
CREATE TABLE IF NOT EXISTS story_lifecycle_tracking (\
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
    
    -- Story deduplication & Stage Tracing Pointers
    story_id TEXT,
    has_breaking_card BOOLEAN NOT NULL DEFAULT FALSE,
    breaking_card_id TEXT,
    breaking_synthesized_at TIMESTAMPTZ,
    has_week1_card BOOLEAN NOT NULL DEFAULT FALSE,
    week1_card_id TEXT,
    week1_synthesized_at TIMESTAMPTZ,
    has_month1_card BOOLEAN NOT NULL DEFAULT FALSE,
    month1_card_id TEXT,
    month1_synthesized_at TIMESTAMPTZ,
    is_final_outcome BOOLEAN NOT NULL DEFAULT FALSE,
    
    metadata JSONB DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_lifecycle_cluster ON story_lifecycle_tracking (cluster_id);
CREATE INDEX IF NOT EXISTS idx_lifecycle_story_id ON story_lifecycle_tracking (story_id);
CREATE INDEX IF NOT EXISTS idx_lifecycle_eligible ON story_lifecycle_tracking (weekly_synthesis_eligible, monthly_synthesis_eligible, last_activity_at DESC);
CREATE INDEX IF NOT EXISTS idx_lifecycle_uncovered_breaking ON story_lifecycle_tracking (has_breaking_card, peak_heat_score DESC);

-- 9. Intelligence Cards (Dual-Mode Production Cards)
CREATE TABLE IF NOT EXISTS intelligence_cards (\
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    card_id TEXT NOT NULL UNIQUE,                       -- evt_ent_resident_evil_box_office_record_2026_breaking
    story_id TEXT NOT NULL,                             -- evt_ent_resident_evil_box_office_record_2026
    cluster_id TEXT NOT NULL REFERENCES staged_dossiers(cluster_id) ON DELETE CASCADE,
    
    -- Lifecycle Stage
    lifecycle_horizon VARCHAR(32) NOT NULL DEFAULT 'breaking', -- 'breaking', 'update1', 'update2'
    stage_sequence INT NOT NULL DEFAULT 0,                     -- 0 = breaking, 1 = update1 (week 1), 2 = update2 (month 1)
    is_final_outcome BOOLEAN NOT NULL DEFAULT FALSE,
    
    -- Provenance & Metadata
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
    
    -- Serving Metrics
    cultural_heat_score DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    audience_interest_pct INT NOT NULL DEFAULT 0,
    consensus_delta VARCHAR(64) NOT NULL DEFAULT 'divided_backlash',
    
    -- Dual-Mode JSON Payloads (Matching apps/intelligence-cards-web)
    mode_1_quick_read JSONB NOT NULL,
    mode_2_deep_analytical_dossier JSONB NOT NULL,
    frontend_serving_metrics JSONB NOT NULL,
    
    -- Publishing Status
    run_id TEXT,                                        -- e.g. run_20260927_120000
    status VARCHAR(32) NOT NULL DEFAULT 'SYNTHESIZED',  -- 'SYNTHESIZED', 'PUBLISHED', 'FAILED', 'ARCHIVED'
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
UPDATE articles SET vertical = 'entertainment' WHERE vertical = 'content' OR vertical = 'entertainments';
UPDATE staged_dossiers SET vertical = 'entertainment' WHERE vertical = 'content' OR vertical = 'entertainments';
UPDATE sources SET vertical = 'entertainment' WHERE vertical = 'content' OR vertical = 'entertainments';
UPDATE scrape_queue SET vertical = 'entertainment' WHERE vertical = 'content' OR vertical = 'entertainments';

-- Migrate legacy multi-vertical rows to strict single fields based on JEV archetypes and title semantics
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
  AND canonical_headline ~* '(gpt-[0-9]|llm|openai|claude|gemini|chatgpt|deepseek|mistral|llama|copilot|agentic|\mai\b)';

UPDATE staged_dossiers
SET vertical = 'startup'
WHERE vertical LIKE '%,%'
  AND canonical_headline ~* '(\$1b|\$[0-9]|arr|annualized revenue|funding|seed round|series [a-c]|valuation|y combinator|startup|founder)';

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
  AND title ~* '(gpt-[0-9]|llm|openai|claude|gemini|chatgpt|deepseek|mistral|llama|copilot|agentic|\mai\b)';

UPDATE articles
SET vertical = 'startup'
WHERE vertical LIKE '%,%'
  AND title ~* '(\$1b|\$[0-9]|arr|annualized revenue|funding|seed round|series [a-c]|valuation|y combinator|startup|founder)';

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
