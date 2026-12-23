"""End-to-end pipeline tests: collector -> MPCI index -> MJPI, on an in-memory store
and the mock ArcGIS transport. The same scenarios run against real Postgres +
PostgREST in tests/integration."""

from datetime import date, timedelta

import json

import httpx
import pytest

from portwatch import mjpi_calc as calc
from portwatch.client import PortWatchClient
from portwatch.config import Settings
from scripts import collect_portwatch, fetch_portwatch_ports, mjpi, pipeline_health
from arcgis_mock import ArcGISMock, synthetic
from fakes import FakeClock, FakeStore

TODAY = date(2026, 12, 9)
END = date(2026, 12, 4)
SNAPSHOTS = ["JPTYO", "JPYOK", "JPNGO", "KRPUS", "NLRTM", "USLAX", "USLGB", "CNSHA", "SGSIN"]
MAPPED = {"JPTYO": "port1305", "JPYOK": "port1417", "JPKWS": "port555", "JPNGO": "port786", "JPOSA": "port862",
          "JPUKB": "port581", "JPHKT": "port439", "KRPUS": "port1065", "NLRTM": "port1114", "USLAX": "port664",
          "CNSHA": "port1188", "SGSIN": "port1201"}


@pytest.fixture(autouse=True)
def env(monkeypatch, tmp_path):
    for k in ("PORTWATCH_PORT_MAP", "PORTWATCH_WATCHLIST", "ECONDB_WATCHLIST", "GITHUB_OUTPUT", "GITHUB_STEP_SUMMARY"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("PORTWATCH_JITTER_SECONDS", "0")
    monkeypatch.setenv("MPCI_REPORT_DIR", str(tmp_path / "reports"))
    monkeypatch.setenv("MPCI_RUN_KEY", "test-run")
    return tmp_path


def client_for(mock):
    settings = Settings.from_env()
    return PortWatchClient(settings, http=httpx.Client(transport=mock.transport()), clock=FakeClock())


def run_all(store, mock, today=TODAY):
    client = client_for(mock)
    codes = (collect_portwatch.main(store=store, client=client, today=today),
             fetch_portwatch_ports.main(store=store, today=today),
             mjpi.main(store=store, today=today))
    return codes, client


def last_report(store, job):
    return [r for r in store.runs if r["job"] == job][-1]["summary"]


def values_snapshot(store):
    daily = {k: {c: v for c, v in r.items() if c != "updated_at"} for k, r in store.daily.items()}
    mj = {k: {c: v for c, v in r.items() if c != "updated_at"} for k, r in store.mjpi_daily.items()}
    pub = {k: {c: v for c, v in r.items() if c not in ("gate_checked_at",)} for k, r in store.publication.items()}
    snaps = {k: {c: v for c, v in r.items() if c not in ("portwatch_checked_at", "portwatch_updated_at")}
             for k, r in store.snapshots.items()}
    return daily, mj, pub, snaps


@pytest.fixture
def fresh():
    return FakeStore(SNAPSHOTS), ArcGISMock(data_end=END)


# ── happy path, single collection, mapping ──────────────────────────────
def test_fresh_pipeline_collects_each_port_once_and_publishes(fresh):
    store, mock = fresh
    codes, client = run_all(store, mock)
    assert codes == (0, 0, 0)
    rep = last_report(store, "portwatch_collect")
    status = {p["port"]: p["status"] for p in rep["ports"]}
    assert all(status[c] == "ok" for c in MAPPED)
    assert status["USLGB"] == "alias"
    assert store.port_map["SGSIN"]["portwatch_name"] == "Singapore"            # not Serangoon Harbor
    assert store.port_map["CNSHA"]["match_method"] == "manual"
    assert store.snapshots["USLGB"]["portwatch_quality_status"] == "alias:USLAX"
    # no duplicate collection: catalog once, each portid exactly one range
    assert mock.count("catalog") == 1
    for code, pid in MAPPED.items():
        first = [r for r in mock.requests if r.get("portid") == pid]
        assert {r["params"]["resultOffset"] for r in first} == {str(i * 1000) for i in range(len(first))}
    # JPTYO is used by both MPCI and MJPI and was fetched from 2019 (MJPI history), once
    jptyo = [p for p in rep["ports"] if p["port"] == "JPTYO"][0]
    assert jptyo["consumers"] == ["mjpi", "mpci"] and jptyo["required_start"] == "2019-01-01"
    assert len(jptyo["ranges"]) == 1 and jptyo["ranges"][0]["reason"] == "initial"
    # JP5 ports collected before everything else
    order = [r.get("portid") for r in mock.requests if r["kind"] == "daily"]
    first_non_jp = next(i for i, p in enumerate(order) if p not in {MAPPED[c] for c in calc.JP5})
    assert set(order[:first_non_jp]) == {MAPPED[c] for c in calc.JP5}
    # coverage / freshness recorded
    st = store.port_status["JPTYO"]
    assert st["data_through"] == END.isoformat() and st["coverage_pct"] == 100.0 and st["missing_days"] == 0
    # MPCI updated, MJPI published
    assert store.snapshots["KRPUS"]["portwatch_quality_status"] == "ok"
    assert store.snapshots["KRPUS"]["final_mpci"] is not None
    pub = store.publication["JP5"]
    assert pub["gate_status"] == "publish" and pub["obs_date"] == END.isoformat() and pub["baseline_years"] == 3
    assert all(r["calc_version"] == calc.CALC_VERSION for r in store.mjpi_daily.values())
    assert store.locks == {}


def test_idempotent_repeated_execution(fresh):
    store, mock = fresh
    run_all(store, mock)
    before = values_snapshot(store)
    published_at = store.publication["JP5"]["published_at"]
    n = len(mock.requests)
    codes, client = run_all(store, mock)
    assert codes == (0, 0, 0)
    assert values_snapshot(store) == before
    assert store.publication["JP5"]["published_at"] == published_at
    second = mock.requests[n:]
    assert all(r["kind"] == "daily" for r in second)                 # no catalog refetch
    assert len(second) == len(MAPPED)                                 # one tail request per mapped port
    assert len(store.validation) == len(calc.scopes())               # one row per scope per day


# ── gaps ─────────────────────────────────────────────────────────────────
def test_historical_gap_recovery_including_leading_gap(fresh):
    store, mock = fresh
    run_all(store, mock)
    reference = values_snapshot(store)
    for d in [date(2019, 1, 1) + timedelta(days=i) for i in range(45)]:        # leading gap
        store.daily.pop(("JPOSA", d.isoformat()), None)
    for d in (date(2023, 5, 5), date(2025, 8, 1), date(2025, 8, 2)):            # interior gaps
        store.daily.pop(("JPOSA", d.isoformat()), None)
    store.daily[("JPUKB", "2024-03-03")]["import_container"] = None              # incomplete row
    codes, _ = run_all(store, mock)
    assert codes == (0, 0, 0)
    assert values_snapshot(store)[0] == reference[0]
    rep = [p for p in last_report(store, "portwatch_collect")["ports"] if p["port"] == "JPOSA"][0]
    assert {r["reason"] for r in rep["ranges"]} >= {"tail", "leading_gap", "interior_gap"}
    assert store.missing == {}


def test_source_gap_goes_on_cooldown(fresh):
    store, mock = fresh
    hole = date(2024, 6, 6)
    mock.overrides[("port581", hole)] = None
    run_all(store, mock)
    assert ("JPUKB", hole.isoformat()) not in store.daily
    n = mock.count("daily", "port581")
    run_all(store, mock)                       # first run was "initial"; this run asks for the hole
    assert ("JPUKB", hole.isoformat()) in store.missing
    asked = mock.count("daily", "port581") - n
    run_all(store, mock)                       # on cooldown: tail only
    assert mock.count("daily", "port581") - n - asked == 1


# ── failure isolation, LKG, gate ────────────────────────────────────────
def test_partial_port_failure_is_isolated_and_keeps_last_known_good(fresh, env):
    store, mock = fresh
    run_all(store, mock)
    lkg = dict(store.snapshots["NLRTM"])
    for d in ("2026-11-25", "2026-11-26", "2026-11-27"):
        store.daily.pop(("NLRTM", d))
    mock.persistent_faults["daily:port1114"] = {"type": "http5xx", "status": 503}
    codes, _ = run_all(store, mock)
    assert codes == (0, 0, 0)
    rep = last_report(store, "portwatch_collect")
    assert [f["port"] for f in rep["failed_ports"]] == ["NLRTM"]
    assert rep["headline"]["jp5_all_ok"]
    snap = store.snapshots["NLRTM"]
    assert snap["portwatch_quality_status"] == "incomplete_window"
    for k in ("final_mpci", "portwatch_historic_index", "mpci_period_end"):
        assert snap[k] == lkg[k]
    assert store.publication["JP5"]["gate_status"] == "publish"   # unrelated global failure does not block MJPI
    code, errors, _ = pipeline_health.evaluate(str(env / "reports"))
    assert code == 1 and any("NLRTM" in e for e in errors)


def test_jp_port_failure_holds_mjpi_and_keeps_published_value(fresh):
    store, mock = fresh
    run_all(store, mock)
    published = dict(store.publication["JP5"])
    later = TODAY + timedelta(days=25)
    mock.data_end = END + timedelta(days=25)
    mock.persistent_faults["daily:port862"] = {"type": "json429", "detail": "Retry after 1 sec."}
    codes, _ = run_all(store, mock, today=later)
    assert codes == (0, 0, 0)
    pub = store.publication["JP5"]
    assert pub["gate_status"] == "hold" and any(r.startswith("stale_") for r in pub["gate_reasons"])
    for k in ("obs_date", "mjpi", "input_hash", "published_at"):
        assert pub[k] == published[k]
    assert store.publication["JPTYO"]["obs_date"] == mock.data_end.isoformat()   # other scopes move on
    assert store.port_status["JPOSA"]["last_status"] in ("failed", "partial")


def test_missing_vs_zero_end_to_end(fresh):
    store, mock = fresh
    null_day, zero_day = END - timedelta(days=3), END - timedelta(days=40)
    mock.overrides[("port862", null_day)] = {"import_container": None}
    mock.overrides[("port581", zero_day)] = {"import_container": 0, "export_container": 0}
    run_all(store, mock)
    assert store.daily[("JPOSA", null_day.isoformat())]["import_container"] is None
    assert store.daily[("JPUKB", zero_day.isoformat())]["import_container"] == 0
    assert ("JP5", END.isoformat()) not in store.mjpi_daily
    assert ("JP5", (null_day - timedelta(days=1)).isoformat()) in store.mjpi_daily
    assert store.publication["JP5"]["obs_date"] == (null_day - timedelta(days=1)).isoformat()
    # source fixes the value -> recovered on the next run (tail refresh)
    del mock.overrides[("port862", null_day)]
    run_all(store, mock)
    assert store.publication["JP5"]["obs_date"] == END.isoformat()


def test_stale_observations_hold_both_indices(fresh):
    store, mock = fresh
    mock.data_end = TODAY - timedelta(days=40)
    codes, _ = run_all(store, mock)
    assert codes == (0, 0, 0)
    assert store.snapshots["KRPUS"]["portwatch_quality_status"] == "stale"
    assert store.snapshots["KRPUS"].get("final_mpci") is None
    assert store.publication["JP5"]["gate_status"] == "hold"
    assert store.publication["JP5"].get("mjpi") is None
    assert store.port_status["KRPUS"]["data_through"] == mock.data_end.isoformat()


def test_conflicting_duplicates_from_source(fresh):
    store, mock = fresh
    d = END - timedelta(days=60)
    mock.overrides[("port1305", d)] = [synthetic("port1305", d), {**synthetic("port1305", d), "import_container": 1.0}]
    run_all(store, mock)
    assert ("JPTYO", d.isoformat()) not in store.daily
    rep = [p for p in last_report(store, "portwatch_collect")["ports"] if p["port"] == "JPTYO"][0]
    assert any(i["kind"] == "conflicting_duplicate" for i in rep["issues"])
    assert store.publication["JP5"]["obs_date"] == END.isoformat()


def test_epoch_iso_and_timestamp_dates_all_store_identically():
    stores = []
    for fmt in ("epoch", "iso", "iso_ts"):
        store, mock = FakeStore(["KRPUS"]), ArcGISMock(data_end=END, date_format=fmt)
        run_all(store, mock)
        stores.append(values_snapshot(store)[0])
    assert stores[0] == stores[1] == stores[2]


# ── rate limits / breaker in the full run ───────────────────────────────
def test_rate_limits_are_absorbed_and_counted(fresh):
    store, mock = fresh
    mock.add_faults("daily", {"type": "json429"}, {"type": "http429", "retry_after": "5"}, {"type": "http5xx"})
    mock.add_faults("catalog", {"type": "timeout"})
    codes, client = run_all(store, mock)
    assert codes == (0, 0, 0)
    rep = last_report(store, "portwatch_collect")
    assert rep["headline"]["collection_failures"] == 0
    s = rep["request_stats"]
    assert (s["rate_limited_json"], s["rate_limited_http"], s["server_errors"], s["timeouts"]) == (1, 1, 1, 1)
    assert s["retries"] == 4


def test_global_outage_opens_breaker_after_jp_ports_and_bounds_requests(fresh):
    store, mock = fresh
    mock.persistent_faults["daily"] = {"type": "http5xx", "status": 502}
    codes, client = run_all(store, mock)
    assert codes == (0, 0, 0)
    s = client.stats
    assert s.breaker_opened >= 1
    cfg = Settings()
    assert mock.count("daily") == cfg.breaker_threshold * cfg.max_attempts_per_request + cfg.breaker_max_waits
    rep = last_report(store, "portwatch_collect")
    kinds = {p["port"]: p for p in rep["failed_ports"]}
    assert kinds["NLRTM"]["kind"] == "not_attempted"
    assert store.publication["JP5"]["gate_status"] == "hold"


# ── database failures, locks, mapping safety ────────────────────────────
def test_database_write_failure_and_safe_recovery(fresh):
    store, mock = fresh
    store.fail_daily_upsert_after_rows = 1200          # dies inside JPTYO's first batch write
    codes, _ = run_all(store, mock)
    assert codes == (0, 0, 0)
    assert store.port_status["JPTYO"]["last_status"] == "failed"
    assert store.port_status["JPTYO"]["last_error_kind"] == "db_or_internal"
    assert store.publication["JP5"]["gate_status"] == "hold"
    store.fail_daily_upsert_after_rows = None
    codes, _ = run_all(store, mock)
    assert codes == (0, 0, 0)
    clean_store, clean_mock = FakeStore(SNAPSHOTS), ArcGISMock(data_end=END)
    run_all(clean_store, clean_mock)
    assert values_snapshot(store)[0] == values_snapshot(clean_store)[0]
    assert store.publication["JP5"]["mjpi"] == clean_store.publication["JP5"]["mjpi"]


def test_lock_held_by_other_run_blocks_all_writes(fresh):
    store, mock = fresh
    store.try_lock("portwatch-pipeline", "someone-else", 3600)
    codes, _ = run_all(store, mock)
    assert codes == (75, 75, 75)
    assert mock.requests == [] and store.daily == {} and store.publication == {}


def test_lock_lost_mid_run_stops_writing(fresh):
    store, mock = fresh
    original = store.upsert_port_status
    def steal(rows):
        original(rows)
        store.locks["portwatch-pipeline"] = {"holder": "intruder", "expires": store.now + timedelta(hours=1)}
    store.upsert_port_status = steal
    code = collect_portwatch.main(store=store, client=client_for(mock), today=TODAY)
    assert code == 75
    assert len(store.port_status) == 1          # stopped right after the first port


def test_stored_rows_with_other_portid_are_not_mixed(fresh):
    store, mock = fresh
    store.daily[("JPTYO", "2026-01-01")] = {"port_code": "JPTYO", "portwatch_portid": "port9999",
                                            "recorded_date": "2026-01-01"}
    run_all(store, mock)
    assert store.port_status["JPTYO"]["last_status"] == "mapping_conflict"
    assert mock.count("daily", "port1305") == 0


def test_legacy_fuzzy_mapping_is_retired(fresh):
    store, mock = fresh
    store.port_map["USLGB"] = {"port_code": "USLGB", "portwatch_portid": "port664", "match_method": "geo_name",
                               "is_active": True, "updated_at": "2026-12-01"}
    run_all(store, mock)
    assert store.port_map["USLGB"]["is_active"] is False


def test_reviewed_remap_supersedes_old_portid_rows(fresh):
    store, mock = fresh
    # legacy code stored Serangoon Harbor (port1182) under SGSIN with a "locode" match
    store.port_map["SGSIN"] = {"port_code": "SGSIN", "portwatch_portid": "port1182", "match_method": "locode",
                               "is_active": True, "updated_at": "2026-12-08"}
    for i in range(500):
        d = (END - timedelta(days=i)).isoformat()
        store.daily[("SGSIN", d)] = {"port_code": "SGSIN", "portwatch_portid": "port1182", "recorded_date": d,
                                     "portcalls_container": 1, "import_container": 1.0, "export_container": 1.0}
    codes, _ = run_all(store, mock)
    assert codes == (0, 0, 0)
    assert store.port_status["SGSIN"]["last_status"] == "ok"
    window = [r for (c, d), r in store.daily.items() if c == "SGSIN" and d >= (TODAY - timedelta(days=400)).isoformat()]
    assert window and all(r["portwatch_portid"] == "port1201" for r in window)
    assert store.port_map["SGSIN"]["portwatch_portid"] == "port1201"
    assert store.snapshots["SGSIN"]["portwatch_quality_status"] == "ok"
    assert store.snapshots["SGSIN"]["portwatch_recent_activity"] > 1   # computed from port1201, not the old rows
    rep = [p for p in last_report(store, "portwatch_collect")["ports"] if p["port"] == "SGSIN"][0]
    assert any(i["kind"] == "superseded_portid" for i in rep["issues"])


def test_snapshot_write_failure_reported(fresh, env):
    store, mock = fresh
    store.fail_snapshot_update_for = {"KRPUS"}
    codes, _ = run_all(store, mock)
    assert codes == (0, 0, 0)
    assert last_report(store, "mpci_portwatch_index")["headline"]["status"] == "partial"
    assert pipeline_health.evaluate(str(env / "reports"))[0] == 1


def test_health_ok_on_clean_run(fresh, env):
    store, mock = fresh
    run_all(store, mock)
    code, errors, warnings = pipeline_health.evaluate(str(env / "reports"))
    assert code == 0 and errors == [] and warnings == []


def test_source_revision_four_weeks_back_is_picked_up(fresh):
    # Seen in production 2026-12-08: PortWatch revised Osaka 11-07..11-12 (~4 weeks before the newest
    # day) after they had been stored; a 14-day refresh kept the stale values (MJPI JPOSA 99.8 vs 101.5).
    store, mock = fresh
    run_all(store, mock)
    before = dict(store.publication["JP5"])
    revised = END - timedelta(days=27)
    mock.overrides[("port862", revised)] = {"import_container": synthetic("port862", revised)["import_container"] * 1.5}
    run_all(store, mock)
    assert store.daily[("JPOSA", revised.isoformat())]["import_container"] == \
        synthetic("port862", revised)["import_container"] * 1.5
    after = store.publication["JP5"]
    assert after["obs_date"] == before["obs_date"] and after["mjpi"] > before["mjpi"]
    assert after["input_hash"] != before["input_hash"] and after["published_at"] != before["published_at"]


# ── source throttling (PortWatch JSON 429) ──────────────────────────────
def test_source_rate_limit_on_fresh_data_is_a_warning_not_a_failure(fresh, env):
    store, mock = fresh
    run_all(store, mock)
    mock.persistent_faults["daily:port1305"] = {"type": "json429", "detail": "Too many requests."}
    codes, _ = run_all(store, mock, today=TODAY + timedelta(days=1))
    assert codes == (0, 0, 0)
    rep = last_report(store, "portwatch_collect")
    assert any(f["port"] == "JPTYO" and f["kind"] == "rate_limited" for f in rep["failed_ports"])
    code, errors, warnings = pipeline_health.evaluate(str(env / "reports"))
    assert code == 0 and not errors
    assert any("JPTYO" in w and "throttled" in w for w in warnings)


def test_source_rate_limit_past_staleness_limit_still_fails(fresh, env):
    store, mock = fresh
    run_all(store, mock)
    mock.persistent_faults["daily:port1305"] = {"type": "json429", "detail": "Too many requests."}
    run_all(store, mock, today=TODAY + timedelta(days=30))
    code, errors, _ = pipeline_health.evaluate(str(env / "reports"))
    assert code == 1 and any("JPTYO" in e for e in errors)


def test_non_throttle_failure_still_fails(tmp_path):
    rep = tmp_path / "r"
    rep.mkdir()
    (rep / "portwatch_collect.json").write_text(json.dumps({
        "headline": {"status": "partial", "as_of": "2026-12-22"},
        "failed_ports": [{"port": "NLRTM", "status": "failed", "kind": "transient", "error": "HTTP 503",
                          "data_through": "2026-12-11"}]}))
    (rep / "mpci_portwatch_index.json").write_text(json.dumps({"headline": {"status": "ok"}}))
    (rep / "mjpi.json").write_text(json.dumps({"headline": {"status": "ok"}}))
    code, errors, _ = pipeline_health.evaluate(str(rep))
    assert code == 1 and any("NLRTM" in e for e in errors)
