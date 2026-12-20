-- ==============================================================================
-- Evinous Migration 000004: Intelligence Cards & Story Lifecycle Horizons
-- Creates the intelligence_cards table for Dual-Mode cards (Mode 1 & Mode 2)
-- and upgrades story_lifecycle_tracking with stage pointers (breaking, update1, update2)
-- to enforce the "never double-cover breaking news" and narrative trace-back invariant.
-- ==============================================================================

-- 1. Create Dedicated Intelligence Cards Table
CREATE TABLE IF NOT EXISTS intelligence_cards (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    card_id TEXT NOT NULL UNIQUE,                       -- evt_ent_resident_evil_box_office_record_2026_breaking
    story_id TEXT NOT NULL,                             -- evt_ent_resident_evil_box_office_record_2026 (persists across breaking, update1, update2)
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
    
    -- Dual-Mode JSON Payloads (Matching apps/intelligence-cards-web types)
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

-- 2. Upgrade Story Lifecycle Tracking with Card Trace-Back Pointers
ALTER TABLE story_lifecycle_tracking
    ADD COLUMN IF NOT EXISTS story_id TEXT,
    ADD COLUMN IF NOT EXISTS has_breaking_card BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS breaking_card_id TEXT REFERENCES intelligence_cards(card_id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS breaking_synthesized_at TIMESTAMPTZ,
    
    ADD COLUMN IF NOT EXISTS has_week1_card BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS week1_card_id TEXT REFERENCES intelligence_cards(card_id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS week1_synthesized_at TIMESTAMPTZ,
    
    ADD COLUMN IF NOT EXISTS has_month1_card BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS month1_card_id TEXT REFERENCES intelligence_cards(card_id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS month1_synthesized_at TIMESTAMPTZ,
    
    ADD COLUMN IF NOT EXISTS is_final_outcome BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS idx_lifecycle_story_id ON story_lifecycle_tracking (story_id);
CREATE INDEX IF NOT EXISTS idx_lifecycle_uncovered_breaking ON story_lifecycle_tracking (has_breaking_card, peak_heat_score DESC);

-- 3. Upgrade Staged Dossiers with Synthesis Pointers
ALTER TABLE staged_dossiers
    ADD COLUMN IF NOT EXISTS active_card_id TEXT REFERENCES intelligence_cards(card_id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS lifecycle_horizon VARCHAR(32) NOT NULL DEFAULT 'breaking',
    ADD COLUMN IF NOT EXISTS stage_sequence INT NOT NULL DEFAULT 0;
