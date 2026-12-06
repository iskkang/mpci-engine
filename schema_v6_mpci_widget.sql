-- ================================================================
-- MPCI Engine - Schema v6: EconDB widget-based current index (2026-12)
-- EconDB search/ports blocked from GitHub Actions → current index rebuilt
-- from containers-in-terminal / weekly-schedule-profile / omissions widgets.
-- See api/mpci_core.py (compute_mpci_widget) and scripts/compute_mpci.py.
-- ================================================================

ALTER TABLE port_snapshots ADD COLUMN IF NOT EXISTS econdb_yard_score FLOAT;
ALTER TABLE port_snapshots ADD COLUMN IF NOT EXISTS econdb_berth_score FLOAT;
ALTER TABLE port_snapshots ADD COLUMN IF NOT EXISTS econdb_blank_score FLOAT;
ALTER TABLE port_snapshots ADD COLUMN IF NOT EXISTS econdb_index_parts TEXT;
ALTER TABLE port_snapshots ADD COLUMN IF NOT EXISTS econdb_data_week DATE;

ALTER TABLE port_metrics_history ADD COLUMN IF NOT EXISTS econdb_yard_score FLOAT;
ALTER TABLE port_metrics_history ADD COLUMN IF NOT EXISTS econdb_berth_score FLOAT;
ALTER TABLE port_metrics_history ADD COLUMN IF NOT EXISTS econdb_blank_score FLOAT;
ALTER TABLE port_metrics_history ADD COLUMN IF NOT EXISTS econdb_index_parts TEXT;
