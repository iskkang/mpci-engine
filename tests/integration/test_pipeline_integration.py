"""Full pipeline against a disposable Postgres 16 + PostgREST (the production code path:
supabase-py -> PostgREST -> Postgres) and the mock ArcGIS server over real HTTP."""

from __future__ import annotations

from datetime import date, timedelta

import pytest

from portwatch import mjpi_calc as calc
from portwatch.client import PortWatchClient
from portwatch.config import Settings
from scripts import collect_portwatch, fetch_portwatch_ports, mjpi
from arcgis_mock import ArcGISMock
from fakes import FakeClock

TODAY = date(2026, 12, 9)
END = date(2026, 12, 4)
SNAPSHOTS = ["JPTYO", "JPYOK", "JPNGO", "KRPUS", "NLRTM", "USLAX", "USLGB", "CNSHA", "SGSIN"]
DAILY_COLS = ("port_code, portwatch_portid, recorded_date, portcalls, portcalls_container, portcalls_dry_bulk, "
              "portcalls_general_cargo, portcalls_roro, portcalls_tanker, portcalls_cargo, import_total, "
              "export_total, import_container, export_container")
MJPI_COLS = ("scope, obs_date, cont_volume_28d, cont_calls_28d, baseline_28d, mjpi, yoy_pct, baseline_years, "
             "window_days, is_official, calc_version")


@pytest.fixture
def mock(monkeypatch, tmp_path):
    m = ArcGISMock(data_end=END)
    server, base = m.serve()
    for k, v in m.urls(base).items():
        monkeypatch.setenv(k, v)
    monkeypatch.setenv("PORTWATCH_JITTER_SECONDS", "0")
    monkeypatch.setenv("MPCI_REPORT_DIR", str(tmp_path / "reports"))
    monkeypatch.setenv("MPCI_RUN_KEY", "integration")
    for k in ("PORTWATCH_PORT_MAP", "PORTWATCH_WATCHLIST", "ECONDB_WATCHLIST"):
        monkeypatch.delenv(k, raising=False)
    yield m
    server.shutdown()


@pytest.fixture
def seeded(sql):
    for code in SNAPSHOTS:
        sql("INSERT INTO port_snapshots (port_code, port_name, econdb_current_index) VALUES (%s, %s, 40.0)", (code, code))
    for y in range(2019, 2027):
        for m in range(1, 13):
            if (y, m) <= (2026, 10):
                for c in calc.ALL_CODES:
                    sql("INSERT INTO port_throughput VALUES (%s,%s,%s,%s)", (c, y, m, 50000.0 + y * 3 + m * 7))
    return sql


def run_all(store, today=TODAY):
    client = PortWatchClient(Settings.from_env(), clock=FakeClock())
    codes = (collect_portwatch.main(store=store, client=client, today=today),
             fetch_portwatch_ports.main(store=store, today=today),
             mjpi.main(store=store, today=today))
    client.close()
    return codes, client


def digest(sql, table, cols, order):
    return sql(f"SELECT count(*), md5(coalesce(string_agg(t::text, '|' ORDER BY {order}), '')) "
               f"FROM (SELECT {cols} FROM {table}) t")[0]


def state(sql):
    return (digest(sql, "portwatch_port_daily", DAILY_COLS, "port_code, recorded_date"),
            digest(sql, "mjpi_daily", MJPI_COLS, "scope, obs_date"),
            digest(sql, "mjpi_publication", "scope, obs_date, mjpi, input_hash, published_at, gate_status", "scope"),
            digest(sql, "port_snapshots", "port_code, final_mpci, portwatch_historic_index, mpci_period_end, "
                   "portwatch_quality_status, portwatch_data_through", "port_code"))


def run_summary(sql, job):
    return sql("SELECT status, summary FROM mpci_pipeline_runs WHERE job = %s ORDER BY id DESC LIMIT 1", (job,))[0]


# ─────────────────────────────────────────────────────────────────────────
def test_full_pipeline_on_postgrest_and_idempotent_rerun(store, seeded, mock):
    sql = seeded
    codes, client = run_all(store)
    assert codes == (0, 0, 0)
    per_port = dict(sql("SELECT port_code, count(*) FROM portwatch_port_daily GROUP BY 1"))
    assert per_port["JPTYO"] == (END - date(2019, 1, 1)).days + 1           # MJPI history, fetched once
    assert per_port["KRPUS"] == (END - (TODAY - timedelta(days=400))).days + 1
    # fractional tonnage survived the PostgREST round trip (columns widened in schema v8)
    frac = sql("SELECT count(*) FROM portwatch_port_daily WHERE import_container <> trunc(import_container)")[0][0]
    assert frac > 0
    pub = sql("SELECT obs_date, gate_status, baseline_years, calc_version FROM mjpi_publication WHERE scope='JP5'")[0]
    assert pub == (END, "publish", 3, calc.CALC_VERSION)
    st = dict(sql("SELECT port_code, last_status FROM portwatch_port_status"))
    assert st["JPHKT"] == st["CNSHA"] == st["SGSIN"] == st["JPTYO"] == "ok" and st["USLGB"] == "alias"
    assert sql("SELECT portwatch_portid, portwatch_name, match_method FROM portwatch_port_map "
               "WHERE port_code='SGSIN'")[0] == ("port1201", "Singapore", "manual")
    status, summary = run_summary(sql, "portwatch_collect")
    assert status == "ok" and summary["headline"]["jp5_all_ok"]
    assert sql("SELECT count(*) FROM mpci_job_locks")[0][0] == 0             # lease released
    first = state(sql)
    requests_before = len(mock.requests)

    codes, _ = run_all(store)
    assert codes == (0, 0, 0)
    assert state(sql) == first                                                # idempotent
    assert len(mock.requests) - requests_before == len(per_port)              # tail request per port only
    assert sql("SELECT count(*) FROM mjpi_validation WHERE scope='JP5'")[0][0] == 1


def test_gap_recovery_on_postgres(store, seeded, mock):
    sql = seeded
    run_all(store)
    reference = state(sql)[0]
    sql("DELETE FROM portwatch_port_daily WHERE port_code='JPOSA' AND (recorded_date < '2019-03-01' "
        "OR recorded_date IN ('2023-05-05','2025-08-01','2025-08-02'))")
    sql("UPDATE portwatch_port_daily SET export_container = NULL WHERE port_code='JPUKB' AND recorded_date='2024-03-03'")
    codes, _ = run_all(store)
    assert codes == (0, 0, 0)
    assert state(sql)[0] == reference
    assert sql("SELECT count(*) FROM portwatch_missing_dates")[0][0] == 0


def test_partial_failure_keeps_last_known_good(store, seeded, mock):
    sql = seeded
    run_all(store)
    lkg = sql("SELECT final_mpci, portwatch_historic_index, mpci_period_end FROM port_snapshots WHERE port_code='NLRTM'")
    sql("DELETE FROM portwatch_port_daily WHERE port_code='NLRTM' AND recorded_date BETWEEN '2026-11-25' AND '2026-11-27'")
    mock.persistent_faults["daily:port1114"] = {"type": "http5xx", "status": 503}
    codes, _ = run_all(store)
    assert codes == (0, 0, 0)
    assert sql("SELECT final_mpci, portwatch_historic_index, mpci_period_end FROM port_snapshots "
               "WHERE port_code='NLRTM'") == lkg
    assert sql("SELECT portwatch_quality_status FROM port_snapshots WHERE port_code='NLRTM'")[0][0] == "incomplete_window"
    assert sql("SELECT last_status, last_error_kind FROM portwatch_port_status WHERE port_code='NLRTM'")[0] == \
        ("failed", "transient")
    assert sql("SELECT gate_status FROM mjpi_publication WHERE scope='JP5'")[0][0] == "publish"
    _, summary = run_summary(sql, "portwatch_collect")
    assert [f["port"] for f in summary["failed_ports"]] == ["NLRTM"]


def test_database_write_failure_and_recovery(store, seeded, mock):
    sql = seeded
    sql("""CREATE OR REPLACE FUNCTION test_fail_write() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN IF NEW.port_code = 'JPTYO' AND NEW.recorded_date >= '2022-01-01' THEN
             RAISE EXCEPTION 'injected write failure'; END IF; RETURN NEW; END $$""")
    sql("CREATE TRIGGER test_fail_write BEFORE INSERT OR UPDATE ON portwatch_port_daily "
        "FOR EACH ROW EXECUTE FUNCTION test_fail_write()")
    codes, _ = run_all(store)
    assert codes == (0, 0, 0)
    written = sql("SELECT count(*), max(recorded_date) FROM portwatch_port_daily WHERE port_code='JPTYO'")[0]
    assert 0 < written[0] and written[1] < date(2022, 1, 1)                  # earlier chunks committed
    assert sql("SELECT last_status, last_error_kind FROM portwatch_port_status WHERE port_code='JPTYO'")[0] == \
        ("failed", "db_or_internal")
    assert sql("SELECT gate_status, mjpi FROM mjpi_publication WHERE scope='JP5'")[0] == ("hold", None)
    sql("DROP TRIGGER test_fail_write ON portwatch_port_daily")
    codes, _ = run_all(store)
    assert codes == (0, 0, 0)
    assert sql("SELECT count(*) FROM portwatch_port_daily WHERE port_code='JPTYO'")[0][0] == \
        (END - date(2019, 1, 1)).days + 1
    assert sql("SELECT gate_status, obs_date FROM mjpi_publication WHERE scope='JP5'")[0] == ("publish", END)


def test_lock_contention_uses_database_lease(store, seeded, mock):
    sql = seeded
    sql("INSERT INTO mpci_job_locks VALUES ('portwatch-pipeline', 'other-run', now(), now() + interval '1 hour')")
    codes, _ = run_all(store)
    assert codes == (75, 75, 75)
    assert mock.requests == []
    assert sql("SELECT count(*) FROM portwatch_port_daily")[0][0] == 0
    sql("UPDATE mpci_job_locks SET expires_at = now() - interval '1 second'")   # crashed holder -> lease expires
    codes, _ = run_all(store)
    assert codes == (0, 0, 0)


def test_missing_is_null_not_zero_in_postgres(store, seeded, mock):
    sql = seeded
    null_day, zero_day = END - timedelta(days=3), END - timedelta(days=40)
    mock.overrides[("port862", null_day)] = {"import_container": None}
    mock.overrides[("port581", zero_day)] = {"import_container": 0, "export_container": 0}
    run_all(store)
    assert sql("SELECT import_container FROM portwatch_port_daily WHERE port_code='JPOSA' AND recorded_date=%s",
               (null_day,))[0][0] is None
    assert sql("SELECT import_container FROM portwatch_port_daily WHERE port_code='JPUKB' AND recorded_date=%s",
               (zero_day,))[0][0] == 0
    assert sql("SELECT count(*) FROM mjpi_daily WHERE scope='JP5' AND obs_date >= %s", (null_day,))[0][0] == 0
    assert sql("SELECT obs_date FROM mjpi_publication WHERE scope='JP5'")[0][0] == null_day - timedelta(days=1)


def test_mjpi_reproducible_from_database(store, seeded, mock):
    sql = seeded
    run_all(store)
    before = digest(sql, "mjpi_daily", MJPI_COLS, "scope, obs_date")
    stored_hash = sql("SELECT input_hash FROM mjpi_publication WHERE scope='JP5'")[0][0]
    # independent recomputation from the stored rows
    daily = {}
    for code in calc.JP5:
        rows = sql("SELECT recorded_date, import_container, export_container, portcalls_container "
                   "FROM portwatch_port_daily WHERE port_code=%s", (code,))
        daily[code] = calc.port_series([{"recorded_date": r[0].isoformat(), "import_container": r[1],
                                         "export_container": r[2], "portcalls_container": r[3]} for r in rows])
    assert calc.input_hash(calc.combine(daily, calc.JP5)) == stored_hash
    assert mjpi.main(store=store, today=TODAY) == 0
    assert digest(sql, "mjpi_daily", MJPI_COLS, "scope, obs_date") == before


def test_rate_limits_and_network_faults_over_http(store, seeded, mock):
    sql = seeded
    mock.add_faults("catalog", {"type": "json429"})
    # first daily request: three different failures, succeeds on its 4th (last allowed) attempt
    mock.add_faults("daily", {"type": "http429", "retry_after": "not-a-number"}, {"type": "connect"},
                    {"type": "http5xx", "status": 502})
    mock.add_faults("daily:port1065", {"type": "json500"}, {"type": "html200"})
    codes, client = run_all(store)
    assert codes == (0, 0, 0)
    status, summary = run_summary(sql, "portwatch_collect")
    assert status == "ok"
    s = summary["request_stats"]
    assert s["rate_limited_json"] == 1 and s["rate_limited_http"] == 1
    assert s["connection_errors"] == 1 and s["server_errors"] == 2 and s["invalid_responses"] == 1
    assert s["retries"] == 6
    assert sql("SELECT gate_status FROM mjpi_publication WHERE scope='JP5'")[0][0] == "publish"


def test_stale_source_holds_indices(store, seeded, mock):
    sql = seeded
    mock.data_end = TODAY - timedelta(days=40)
    codes, _ = run_all(store)
    assert codes == (0, 0, 0)
    assert sql("SELECT portwatch_quality_status, final_mpci FROM port_snapshots WHERE port_code='KRPUS'")[0] == \
        ("stale", None)
    pub = sql("SELECT gate_status, mjpi, gate_reasons FROM mjpi_publication WHERE scope='JP5'")[0]
    assert pub[0] == "hold" and pub[1] is None and any(r.startswith("stale_") for r in pub[2])
