-- ==============================================================================
-- Evinous Migration 000002: Intelligence Pipeline & 3072d Vector Embeddings
-- Upgrades schema for Phase 3-7 and Section 5 lifecycle tracking.
-- ==============================================================================

-- 1. Ensure extensions are available
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS vector;

-- 2. Upgrade articles.embedding to vector(3072) if it was previously vector(384)
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 
        FROM information_schema.columns 
        WHERE table_name = 'articles' AND column_name = 'embedding'
    ) THEN
        BEGIN
            ALTER TABLE articles ALTER COLUMN embedding TYPE vector(3072);
        EXCEPTION WHEN OTHERS THEN
            -- In case of existing incompatible 384d data or type lock, reset and convert
            ALTER TABLE articles DROP COLUMN embedding;
            ALTER TABLE articles ADD COLUMN embedding vector(3072);
        END;
    ELSE
        ALTER TABLE articles ADD COLUMN IF NOT EXISTS embedding vector(3072);
    END IF;
END $$;

-- 3. Supplementary indexes for articles and comments
CREATE INDEX IF NOT EXISTS idx_articles_extracted ON articles (extracted_at DESC);
CREATE INDEX IF NOT EXISTS idx_articles_vertical_extracted ON articles (vertical, extracted_at DESC);
CREATE INDEX IF NOT EXISTS idx_comments_extracted ON comments (extracted_at DESC);

-- 4. Clean articles alias view for perpetual retention queries
CREATE OR REPLACE VIEW clean_articles AS 
SELECT * FROM articles;

-- 5. TypeSafe Jev System One Article Evaluations (Phase 4 Pre-Filter)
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

-- 6. Dedicated Dense Semantic Vector Embeddings (Phase 5: 3072d gemini-embedding-2)
CREATE TABLE IF NOT EXISTS article_embeddings (
    article_id TEXT PRIMARY KEY REFERENCES articles(id) ON DELETE CASCADE,
    embedding vector(3072) NOT NULL,
    model VARCHAR(64) NOT NULL DEFAULT 'gemini-embedding-2',
    payload_hash VARCHAR(64),
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_article_embeddings_created ON article_embeddings (created_at DESC);

-- 7. Seeded Radial Anchor Clustered Staged Dossiers (Phase 6 & 7 / Harness Step 1)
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

-- 8. Story Lifecycle Tracking (Section 5: 1-week and 1-month memory)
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
    last_synthesized_at TIMESTAMPTZ,
    metadata JSONB DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_lifecycle_cluster ON story_lifecycle_tracking (cluster_id);
CREATE INDEX IF NOT EXISTS idx_lifecycle_eligible ON story_lifecycle_tracking (weekly_synthesis_eligible, monthly_synthesis_eligible, last_activity_at DESC);
