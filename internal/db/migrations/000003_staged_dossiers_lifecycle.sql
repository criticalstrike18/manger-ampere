-- ==============================================================================
-- Evinous Migration 000003: Staged Dossiers Lifecycle Provenance
-- Preserves narrative lifecycle tracking (is_linked, parent_cluster_id, 
-- parent_canonical_headline, external_origin_date) on staged dossiers
-- for Step 2 Synthesis harness continuity.
-- ==============================================================================

ALTER TABLE staged_dossiers
    ADD COLUMN IF NOT EXISTS is_linked BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS parent_cluster_id TEXT,
    ADD COLUMN IF NOT EXISTS parent_canonical_headline TEXT,
    ADD COLUMN IF NOT EXISTS external_origin_date TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_staged_dossiers_is_linked ON staged_dossiers (is_linked, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_staged_dossiers_parent_cluster ON staged_dossiers (parent_cluster_id) WHERE parent_cluster_id IS NOT NULL;
