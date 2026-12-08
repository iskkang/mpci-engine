"""
Live PortWatch smoke test -> DISPOSABLE local database only.

Runs the real collector against the real IMF PortWatch API twice (initial backfill, then the
steady-state incremental run) followed by the MPCI and MJPI steps, and prints request
statistics. Used to measure API cost; never touches the production Supabase project.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests"))
sys.path.insert(0, os.path.join(ROOT, "tests", "integration"))

import psycopg  # noqa: E402
from supabase import create_client  # noqa: E402

from conftest import _require_local, make_jwt  # noqa: E402
from portwatch.client import PortWatchClient  # noqa: E402
from portwatch.collect import DEFAULT_MPCI_WATCHLIST  # noqa: E402
from portwatch.config import Settings  # noqa: E402
from portwatch.store import SupabaseStore  # noqa: E402
from rest_proxy import start  # noqa: E402
from scripts import collect_portwatch, fetch_portwatch_ports, mjpi  # noqa: E402


def main() -> int:
    dsn, target = os.environ["MPCI_TEST_PG_DSN"], os.environ["MPCI_TEST_POSTGREST_URL"]
    _require_local(dsn, "database")
    _require_local(target, "PostgREST")
    with psycopg.connect(dsn, autocommit=True) as conn:
        for code in sorted(DEFAULT_MPCI_WATCHLIST):
            conn.execute("INSERT INTO port_snapshots (port_code, port_name) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                         (code, code))
    server, url = start(target)
    key = make_jwt(os.environ["MPCI_TEST_JWT_SECRET"])
    os.environ["SUPABASE_URL"], os.environ["SUPABASE_SERVICE_KEY"] = url, key
    store = SupabaseStore(create_client(url, key))
    results = {}
    for label in ("initial_backfill", "steady_state"):
        client = PortWatchClient(Settings.from_env())
        started = datetime.now(timezone.utc)
        code = collect_portwatch.main(store=store, client=client)
        results[label] = {"exit": code, "seconds": round((datetime.now(timezone.utc) - started).total_seconds(), 1),
                          "stats": client.stats.as_dict()}
        client.close()
    results["mpci_exit"] = fetch_portwatch_ports.main(store=store)
    results["mjpi_exit"] = mjpi.main(store=store)
    with psycopg.connect(dsn) as conn:
        results["date_check"] = conn.execute(
            "SELECT port_code, min(recorded_date)::text, max(recorded_date)::text, count(*), "
            "count(*) FILTER (WHERE import_container IS NULL) FROM portwatch_port_daily GROUP BY 1 ORDER BY 1").fetchall()
        results["status"] = conn.execute(
            "SELECT port_code, last_status, coalesce(last_error, ''), data_through::text, coverage_pct "
            "FROM portwatch_port_status ORDER BY 1").fetchall()
        results["port_map"] = conn.execute(
            "SELECT port_code, portwatch_portid, portwatch_name, locode, match_method FROM portwatch_port_map "
            "WHERE is_active ORDER BY 1").fetchall()
        results["mjpi"] = conn.execute(
            "SELECT scope, obs_date::text, mjpi, gate_status, gate_reasons::text FROM mjpi_publication ORDER BY 1").fetchall()
    server.shutdown()
    print(json.dumps(results, indent=2, default=str))
    summary = os.getenv("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as fh:
            fh.write("## Live PortWatch smoke (disposable DB)\n```json\n" + json.dumps(results, indent=2, default=str) + "\n```\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
