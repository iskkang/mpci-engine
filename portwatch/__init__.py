"""Shared IMF PortWatch collection core used by both MPCI and MJPI.

Modules
  config      runtime settings (env driven, validated at start-up)
  dates       observation-date normalization (ArcGIS epoch ms, ISO date, ISO timestamp)
  client      the only place that talks to the PortWatch ArcGIS API
  validation  per-row checks before anything reaches the database
  planning    incremental + historical gap recovery planning
  mapping     LOCODE -> PortWatch portid resolution (strict, no fuzzy matching)
  store       Supabase/PostgREST persistence
  collect     single collection run for the union of MPCI and MJPI ports
  mpci_index  PortWatch historic activity index used inside final MPCI
  mjpi_calc   MJPI calculation and publication gate (pure functions)
"""
