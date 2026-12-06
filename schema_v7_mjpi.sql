-- MPCI Engine - Schema v7: MJPI (MTL Japan Port Activity Index)
CREATE TABLE IF NOT EXISTS mjpi_daily (
  scope TEXT NOT NULL, obs_date DATE NOT NULL,
  cont_volume_28d DOUBLE PRECISION, cont_calls_28d DOUBLE PRECISION, baseline_28d DOUBLE PRECISION,
  mjpi DOUBLE PRECISION, yoy_pct DOUBLE PRECISION, baseline_years INTEGER,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), PRIMARY KEY (scope, obs_date));
CREATE TABLE IF NOT EXISTS mjpi_validation (
  id BIGSERIAL PRIMARY KEY, run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), scope TEXT NOT NULL,
  n_months INTEGER, r_level DOUBLE PRECISION, r_yoy DOUBLE PRECISION, direction_hit DOUBLE PRECISION,
  mape_nowcast DOUBLE PRECISION, details JSONB);
ALTER TABLE mjpi_daily ENABLE ROW LEVEL SECURITY;
ALTER TABLE mjpi_validation ENABLE ROW LEVEL SECURITY;
CREATE POLICY "svc_all" ON mjpi_daily FOR ALL TO service_role USING (true) WITH CHECK (true);
CREATE POLICY "svc_all" ON mjpi_validation FOR ALL TO service_role USING (true) WITH CHECK (true);
-- anon read is intentionally NOT granted until MJPI is validated and approved for publication.
