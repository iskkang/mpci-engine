-- ================================================================
-- MPCI Engine - Schema v8: PortWatch resilience, data quality, MJPI publication gate
-- Apply BEFORE deploying the fix/portwatch-resilience code.
-- Idempotent: safe to run more than once. Does not delete or rewrite data,
-- except the in-place widening of four volume columns (INTEGER -> DOUBLE PRECISION).
-- ================================================================

-- 1. Volumes are tonnage estimates; keep fractions instead of failing inserts.
ALTER TABLE portwatch_port_daily ALTER COLUMN import_total     TYPE DOUBLE PRECISION;
ALTER TABLE portwatch_port_daily ALTER COLUMN export_total     TYPE DOUBLE PRECISION;
ALTER TABLE portwatch_port_daily ALTER COLUMN import_container TYPE DOUBLE PRECISION;
ALTER TABLE portwatch_port_daily ALTER COLUMN export_container TYPE DOUBLE PRECISION;

-- 2. Per-port collection status / freshness / coverage (one row per port, overwritten each run)
CREATE TABLE IF NOT EXISTS portwatch_port_status (
  port_code           VARCHAR(10) PRIMARY KEY,
  portwatch_portid    VARCHAR(30),
  consumers           TEXT,
  required_start      DATE,
  last_status         TEXT,
  last_error_kind     TEXT,
  last_error          TEXT,
  last_attempt_at     TIMESTAMPTZ,
  last_success_at     TIMESTAMPTZ,
  data_through        DATE,
  coverage_pct        DOUBLE PRECISION,
  missing_days        INTEGER,
  missing_recent_28d  INTEGER,
  deferred_days       INTEGER,
  last_requests       INTEGER,
  last_retries        INTEGER,
  last_rows_written   INTEGER,
  last_issue_count    INTEGER,
  catalog_checked_at  TIMESTAMPTZ,
  last_run_key        TEXT
);

-- 3. Dates requested from PortWatch that came back absent/null (gap-recovery cooldown)
CREATE TABLE IF NOT EXISTS portwatch_missing_dates (
  port_code      VARCHAR(10) NOT NULL,
  recorded_date  DATE NOT NULL,
  last_checked   DATE NOT NULL,
  attempts       INTEGER NOT NULL DEFAULT 1,
  reason         TEXT,
  PRIMARY KEY (port_code, recorded_date)
);

-- 4. Run log (one row per job execution)
CREATE TABLE IF NOT EXISTS mpci_pipeline_runs (
  id           BIGSERIAL PRIMARY KEY,
  job          TEXT NOT NULL,
  run_key      TEXT,
  status       TEXT NOT NULL,
  started_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  finished_at  TIMESTAMPTZ,
  summary      JSONB
);
CREATE INDEX IF NOT EXISTS idx_mpci_pipeline_runs_job_time ON mpci_pipeline_runs (job, started_at DESC);

-- 5. Lease lock (prevents concurrent writers; expires on its own if a run dies)
CREATE TABLE IF NOT EXISTS mpci_job_locks (
  lock_name    TEXT PRIMARY KEY,
  holder       TEXT NOT NULL,
  acquired_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  expires_at   TIMESTAMPTZ NOT NULL
);

CREATE OR REPLACE FUNCTION mpci_try_lock(p_name TEXT, p_holder TEXT, p_ttl_seconds INTEGER)
RETURNS BOOLEAN LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO mpci_job_locks AS l (lock_name, holder, acquired_at, expires_at)
  VALUES (p_name, p_holder, NOW(), NOW() + make_interval(secs => p_ttl_seconds))
  ON CONFLICT (lock_name) DO UPDATE
    SET holder = EXCLUDED.holder,
        acquired_at = CASE WHEN l.holder = EXCLUDED.holder THEN l.acquired_at ELSE NOW() END,
        expires_at = EXCLUDED.expires_at
    WHERE l.holder = EXCLUDED.holder OR l.expires_at < NOW();
  RETURN FOUND;
END $$;

CREATE OR REPLACE FUNCTION mpci_release_lock(p_name TEXT, p_holder TEXT)
RETURNS BOOLEAN LANGUAGE plpgsql AS $$
BEGIN
  DELETE FROM mpci_job_locks WHERE lock_name = p_name AND holder = p_holder;
  RETURN FOUND;
END $$;

REVOKE ALL ON FUNCTION mpci_try_lock(TEXT, TEXT, INTEGER) FROM PUBLIC;
REVOKE ALL ON FUNCTION mpci_release_lock(TEXT, TEXT) FROM PUBLIC;
DO $$ BEGIN
  -- Supabase grants EXECUTE on new functions to anon/authenticated by default; the lock is service-only.
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN
    REVOKE EXECUTE ON FUNCTION mpci_try_lock(TEXT, TEXT, INTEGER) FROM anon;
    REVOKE EXECUTE ON FUNCTION mpci_release_lock(TEXT, TEXT) FROM anon;
  END IF;
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN
    REVOKE EXECUTE ON FUNCTION mpci_try_lock(TEXT, TEXT, INTEGER) FROM authenticated;
    REVOKE EXECUTE ON FUNCTION mpci_release_lock(TEXT, TEXT) FROM authenticated;
  END IF;
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN
    GRANT EXECUTE ON FUNCTION mpci_try_lock(TEXT, TEXT, INTEGER) TO service_role;
    GRANT EXECUTE ON FUNCTION mpci_release_lock(TEXT, TEXT) TO service_role;
  END IF;
END $$;

-- 6. MPCI per-port data-quality fields (index values keep their last known good value)
ALTER TABLE port_snapshots ADD COLUMN IF NOT EXISTS portwatch_quality_status TEXT;
ALTER TABLE port_snapshots ADD COLUMN IF NOT EXISTS portwatch_data_through DATE;
ALTER TABLE port_snapshots ADD COLUMN IF NOT EXISTS portwatch_window_missing_days INTEGER;
ALTER TABLE port_snapshots ADD COLUMN IF NOT EXISTS portwatch_checked_at TIMESTAMPTZ;

-- 7. MJPI: provenance on daily rows, official publication (last known good), idempotent validation
ALTER TABLE mjpi_daily ADD COLUMN IF NOT EXISTS window_days INTEGER;
ALTER TABLE mjpi_daily ADD COLUMN IF NOT EXISTS is_official BOOLEAN;
ALTER TABLE mjpi_daily ADD COLUMN IF NOT EXISTS calc_version TEXT;

CREATE TABLE IF NOT EXISTS mjpi_publication (
  scope               TEXT PRIMARY KEY,
  obs_date            DATE,
  mjpi                DOUBLE PRECISION,
  yoy_pct             DOUBLE PRECISION,
  baseline_28d        DOUBLE PRECISION,
  cont_volume_28d     DOUBLE PRECISION,
  cont_calls_28d      DOUBLE PRECISION,
  baseline_years      INTEGER,
  calc_version        TEXT,
  input_hash          TEXT,
  published_at        TIMESTAMPTZ,
  gate_status         TEXT,
  gate_reasons        JSONB,
  gate_checked_at     TIMESTAMPTZ,
  candidate_obs_date  DATE,
  candidate_mjpi      DOUBLE PRECISION
);

ALTER TABLE mjpi_validation ADD COLUMN IF NOT EXISTS validation_date DATE;
ALTER TABLE mjpi_validation ADD COLUMN IF NOT EXISTS calc_version TEXT;
ALTER TABLE mjpi_validation ADD COLUMN IF NOT EXISTS input_hash TEXT;
CREATE UNIQUE INDEX IF NOT EXISTS uq_mjpi_validation_scope_date ON mjpi_validation (scope, validation_date);

-- 8. Row level security: service role only (no anon read until MJPI publication is approved)
ALTER TABLE portwatch_port_status   ENABLE ROW LEVEL SECURITY;
ALTER TABLE portwatch_missing_dates ENABLE ROW LEVEL SECURITY;
ALTER TABLE mpci_pipeline_runs      ENABLE ROW LEVEL SECURITY;
ALTER TABLE mpci_job_locks          ENABLE ROW LEVEL SECURITY;
ALTER TABLE mjpi_publication        ENABLE ROW LEVEL SECURITY;

DO $$
DECLARE t TEXT;
BEGIN
  FOREACH t IN ARRAY ARRAY['portwatch_port_status','portwatch_missing_dates','mpci_pipeline_runs',
                           'mpci_job_locks','mjpi_publication'] LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE tablename = t AND policyname = 'svc_all') THEN
      EXECUTE format('CREATE POLICY "svc_all" ON %I FOR ALL TO service_role USING (true) WITH CHECK (true)', t);
    END IF;
  END LOOP;
END $$;
