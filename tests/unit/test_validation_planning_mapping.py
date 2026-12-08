from datetime import date, timedelta

import pytest

from portwatch.config import Settings
from portwatch.mapping import parse_locodes, parse_manual_map, resolve_from_catalog, resolve_from_stored
from portwatch.planning import plan_ranges
from portwatch.validation import validate_features
from arcgis_mock import CATALOG, synthetic, to_epoch_ms

TODAY = date(2026, 12, 9)
D = date(2026, 12, 1)


def feat(d, **over):
    base = {"date": to_epoch_ms(d), "portid": "port862", **synthetic("port862", d)}
    return {"attributes": {**base, **over}}


def run(features, start=date(2026, 11, 1), end=TODAY):
    return validate_features(features, port_code="JPOSA", portid="port862", start=start, end=end, today=TODAY)


# ── validation ───────────────────────────────────────────────────────────
def test_valid_row_maps_columns_and_keeps_fractions():
    rows, issues = run([feat(D)])
    row = rows[D]
    assert row["recorded_date"] == "2026-12-01" and row["portwatch_portid"] == "port862"
    assert isinstance(row["portcalls_container"], int)
    assert row["import_container"] == synthetic("port862", D)["import_container"]
    assert row["import_total"] == synthetic("port862", D)["import"]
    assert issues == []


@pytest.mark.parametrize("over,kind", [
    ({"portcalls_container": -1}, "invalid_value"),
    ({"import_container": -0.5}, "invalid_value"),
    ({"import_container": float("nan")}, "invalid_value"),
    ({"export_container": float("inf")}, "invalid_value"),
    ({"portcalls": 3.5}, "invalid_value"),
    ({"portcalls": True}, "invalid_value"),
    ({"import": "12"}, "invalid_value"),
    ({"portid": "port999"}, "portid_mismatch"),
    ({"portid": None}, "missing_portid"),
    ({"date": "not a date"}, "invalid_date"),
    ({"date": None}, "invalid_date"),
])
def test_rejected_rows(over, kind):
    rows, issues = run([feat(D, **over)])
    assert rows == {}
    assert [i.kind for i in issues] == [kind]


def test_null_metrics_stay_null_and_are_reported():
    rows, issues = run([feat(D, import_container=None, portcalls_container=None)])
    assert rows[D]["import_container"] is None and rows[D]["portcalls_container"] is None
    assert rows[D]["export_container"] is not None
    assert [i.kind for i in issues] == ["null_metric"]


def test_zero_is_a_real_value():
    rows, issues = run([feat(D, import_container=0, export_container=0, portcalls_container=0)])
    assert rows[D]["import_container"] == 0 and rows[D]["portcalls_container"] == 0
    assert issues == []


def test_out_of_range_and_future_dates():
    rows, issues = run([feat(date(2026, 10, 1)), feat(TODAY + timedelta(days=1))])
    assert rows == {}
    assert sorted(i.kind for i in issues) == ["future_date", "out_of_requested_range"]


def test_identical_duplicates_collapse():
    rows, issues = run([feat(D), feat(D)])
    assert list(rows) == [D] and [i.kind for i in issues] == ["duplicate_identical"]


def test_conflicting_duplicates_drop_the_date():
    rows, issues = run([feat(D), feat(D, import_container=1.0), feat(D + timedelta(days=1))])
    assert D not in rows and D + timedelta(days=1) in rows
    assert [i.kind for i in issues] == ["conflicting_duplicate"]


def test_mixed_date_formats_normalize():
    rows, _ = run([feat(D, date="2026-12-02"), feat(D, date="2026-12-03T00:00:00Z"), feat(date(2026, 12, 4))])
    assert sorted(rows) == [date(2026, 12, 2), date(2026, 12, 3), date(2026, 12, 4)]


def test_malformed_feature():
    rows, issues = run([None, {"geometry": {}}])
    assert rows == {} and {i.kind for i in issues} == {"malformed_feature"}


# ── planning ─────────────────────────────────────────────────────────────
S = Settings(tail_refresh_days=14)


def days(a, b):
    return {a + timedelta(days=i) for i in range((b - a).days + 1)}


def test_initial_collection_fetches_whole_window():
    p = plan_ranges(required_start=date(2019, 1, 1), today=TODAY, present=set(), complete=set(), last_checked={}, settings=S)
    assert [(r.start, r.end, r.reason) for r in p.ranges] == [(date(2019, 1, 1), TODAY, "initial")]


def test_incremental_only_tail_when_history_complete():
    have = days(date(2025, 11, 4), date(2026, 12, 4))
    p = plan_ranges(required_start=date(2025, 11, 4), today=TODAY, present=have, complete=have, last_checked={}, settings=S)
    assert [(r.start, r.end, r.reason) for r in p.ranges] == [(date(2026, 11, 21), TODAY, "tail")]


def test_leading_gap_detected():
    have = days(date(2021, 1, 1), date(2026, 12, 4))
    p = plan_ranges(required_start=date(2019, 1, 1), today=TODAY, present=have, complete=have, last_checked={},
                    settings=Settings(gap_merge_days=1000))
    reasons = {r.reason for r in p.ranges}
    assert reasons == {"tail", "leading_gap"}
    lead = [r for r in p.ranges if r.reason == "leading_gap"][0]
    assert (lead.start, lead.end) == (date(2019, 1, 1), date(2020, 12, 31))


def test_interior_gaps_and_null_rows_are_recovered_and_merged():
    have = days(date(2025, 1, 1), date(2026, 12, 4))
    holes = {date(2025, 6, 1), date(2025, 6, 10), date(2026, 3, 3)}
    complete = have - holes - {date(2025, 9, 9)}       # 9/9 present but with null metrics
    p = plan_ranges(required_start=date(2025, 1, 1), today=TODAY, present=have - holes, complete=complete,
                    last_checked={}, settings=S)
    gaps = [(r.start, r.end) for r in p.ranges if r.reason == "interior_gap"]
    assert (date(2025, 6, 1), date(2025, 6, 10)) in gaps          # merged (9 days apart <= 31)
    assert (date(2025, 9, 9), date(2025, 9, 9)) in gaps
    assert (date(2026, 3, 3), date(2026, 3, 3)) in gaps


def test_gap_cooldown_and_cap_and_deferral():
    have = days(date(2025, 1, 1), date(2026, 12, 4))
    holes = {date(2025, 1, 1) + timedelta(days=60 * i) for i in range(1, 8)}
    checked = {date(2025, 3, 2): TODAY - timedelta(days=2)}       # recently confirmed absent
    p = plan_ranges(required_start=date(2025, 1, 1), today=TODAY, present=have - holes, complete=have - holes,
                    last_checked=checked, settings=Settings(max_gap_ranges_per_port=2, gap_merge_days=0))
    gaps = [r for r in p.ranges if r.reason != "tail"]
    assert len(gaps) == 2
    assert date(2025, 3, 2) in p.cooled_dates
    assert len(p.deferred_dates) == len(holes) - 1 - 2
    # newest gaps chosen first
    assert max(r.end for r in gaps) == max(holes)


def test_gap_adjacent_to_tail_is_folded_into_tail():
    have = days(date(2025, 1, 1), date(2026, 12, 4)) - {date(2026, 11, 20)}
    p = plan_ranges(required_start=date(2025, 1, 1), today=TODAY, present=have, complete=have, last_checked={}, settings=S)
    assert len(p.ranges) == 1 and p.ranges[0].start == date(2026, 11, 20)


# ── mapping ──────────────────────────────────────────────────────────────
def test_parse_helpers():
    assert parse_locodes("JPOSA; JPSAK,jp ukb") == ["JPOSA", "JPSAK", "JPUKB"]
    assert parse_manual_map("uslgb:port664, bad, :x,CNSHA:port900") == {"USLGB": "port664", "CNSHA": "port900"}


def test_resolution_rules():
    codes = ["JPTYO", "JPOSA", "JPHKT", "CNSHA", "SGSIN", "XXDUP"]
    res = resolve_from_catalog(codes, CATALOG, {})
    assert res["JPTYO"].status == "mapped" and res["JPTYO"].portid == "port1305"   # "JP TYO" normalized
    assert res["JPOSA"].portid == "port862"                    # multi-code LOCODE field
    assert res["JPHKT"].status == "unmapped"                   # catalog uses "JP HTD"
    assert res["CNSHA"].status == "unmapped"                   # catalog uses "CN SGH"
    assert res["SGSIN"].status == "ambiguous"                  # Singapore + Serangoon share "SG SIN"
    assert res["XXDUP"].status == "ambiguous"


def test_serangoon_only_match_is_rejected():
    serangoon = [r for r in CATALOG if r["portid"] == "port1182"]
    assert resolve_from_catalog(["SGSIN"], serangoon, {})["SGSIN"].status == "rejected"


def test_reviewed_map_resolves_against_catalog():
    from portwatch.manual_map import REVIEWED_PORT_MAP
    res = resolve_from_catalog(list(REVIEWED_PORT_MAP), CATALOG, REVIEWED_PORT_MAP)
    names = {c: r.name for c, r in res.items()}
    assert all(r.status == "mapped" and r.method == "manual" for r in res.values()), res
    assert names["SGSIN"] == "Singapore" and names["MYPKG"] == "Port Klang" and names["CNSHA"] == "Shanghai"


def test_manual_map_rules():
    res = resolve_from_catalog(["CNSHA", "JPTYO", "SGSIN", "KRPUS"], CATALOG,
                               {"CNSHA": "port900", "JPTYO": "port1417", "SGSIN": "port1182", "KRPUS": "port0"})
    assert res["CNSHA"].status == "mapped" and res["CNSHA"].method == "manual"
    assert res["JPTYO"].status == "conflict"     # contradicts unique LOCODE match
    assert res["SGSIN"].status == "mapped"       # human-reviewed override accepted
    assert res["KRPUS"].status == "rejected"     # portid not in catalog


def test_shared_portid_rejected():
    res = resolve_from_catalog(["USLAX", "USLGB"], CATALOG, {"USLGB": "port664"})
    assert res["USLAX"].status == res["USLGB"].status == "ambiguous"


def test_stored_map_only_trusts_verified_methods():
    stored = {"JPTYO": {"port_code": "JPTYO", "portwatch_portid": "port1305", "match_method": "locode", "is_active": True},
              "CNSHA": {"port_code": "CNSHA", "portwatch_portid": "port1188", "match_method": "geo_name", "is_active": True},
              "JPYOK": {"port_code": "JPYOK", "portwatch_portid": "port1417", "match_method": "locode", "is_active": False}}
    res = resolve_from_stored(["JPTYO", "CNSHA", "JPYOK"], stored, {})
    assert list(res) == ["JPTYO"]
