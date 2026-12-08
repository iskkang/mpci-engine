import random
from datetime import date, timedelta

import pytest

from portwatch import mjpi_calc as calc
from portwatch.config import Settings
from portwatch.mpci_index import calculate
from arcgis_mock import synthetic

END = date(2026, 12, 4)
TODAY = date(2026, 12, 9)
PIDS = {"JPTYO": "port1305", "JPYOK": "port1417", "JPNGO": "port786", "JPOSA": "port862", "JPUKB": "port581",
        "JPKWS": "port555"}


def rows_for(code, start=date(2019, 1, 1), end=END, mutate=None):
    out, d = [], start
    while d <= end:
        s = synthetic(PIDS[code], d)
        r = {"recorded_date": d.isoformat(), "import_container": s["import_container"],
             "export_container": s["export_container"], "portcalls_container": s["portcalls_container"],
             "portcalls": s["portcalls"]}
        if mutate:
            r = mutate(d, r)
        if r is not None:
            out.append(r)
        d += timedelta(days=1)
    return out


def daily(mutators=None, start=date(2019, 1, 1)):
    mutators = mutators or {}
    return {c: calc.port_series(rows_for(c, start=start, mutate=mutators.get(c))) for c in calc.JP5}


# ── reference: v1 algorithm (scripts/mjpi.py before this change) ─────────
def legacy_compute(series):
    days = sorted(series)
    have = set(days)
    roll = {}
    for d in days:
        win = [d - timedelta(days=i) for i in range(28)]
        if all(w in have for w in win):
            roll[d] = (sum(series[w][0] for w in win), sum(series[w][1] for w in win))
    out = {}
    for d, (vol, calls) in roll.items():
        base = []
        for k in range(1, 4):
            try:
                past = d.replace(year=d.year - k)
            except ValueError:
                past = d.replace(year=d.year - k, day=28)
            if past in roll:
                base.append(roll[past][0])
        prev = roll.get(d.replace(year=d.year - 1) if not (d.month == 2 and d.day == 29) else d.replace(year=d.year - 1, day=28))
        out[d.isoformat()] = {
            "mjpi": round(vol / (sum(base) / len(base)) * 100, 1) if base and sum(base) > 0 else None,
            "yoy_pct": round((vol / prev[0] - 1) * 100, 1) if prev and prev[0] > 0 else None,
            "baseline_years": len(base)}
    return out


def test_complete_jp5_is_official_and_matches_v1_on_complete_data():
    series = calc.combine(daily(), calc.JP5)
    rows = calc.compute_index(series)
    last = rows[-1]
    assert last["obs_date"] == END.isoformat()
    assert last["baseline_years"] == 3 and last["is_official"] and last["window_days"] == 28
    legacy = legacy_compute(series)
    for r in rows:
        ref = legacy[r["obs_date"]]
        assert (r["mjpi"], r["yoy_pct"], r["baseline_years"]) == (ref["mjpi"], ref["yoy_pct"], ref["baseline_years"])


def test_formula_by_hand():
    series = calc.combine(daily(), calc.JP5)
    rows = {r["obs_date"]: r for r in calc.compute_index(series)}
    d = END
    vol = sum(series[d - timedelta(days=i)][0] for i in range(28))
    base = [sum(series[calc.years_ago(d, k) - timedelta(days=i)][0] for i in range(28)) for k in (1, 2, 3)]
    assert rows[d.isoformat()]["mjpi"] == round(vol / (sum(base) / 3) * 100, 1)


def test_missing_volume_is_not_zero():
    gap = date(2026, 11, 20)
    drop = {"JPOSA": lambda d, r: {**r, "import_container": None} if d == gap else r}
    series = calc.combine(daily(drop), calc.JP5)
    assert gap not in series                        # day dropped for the whole scope
    rows = {r["obs_date"]: r for r in calc.compute_index(series)}
    # every window containing the gap is absent instead of being computed low
    for i in range(28):
        assert (gap + timedelta(days=i)).isoformat() not in rows
    assert (gap - timedelta(days=1)).isoformat() in rows
    # v1 behaviour for contrast: null -> 0 deflated the index
    v1 = {c: {d: ((v or 0), (k or 0)) for d, (v, k) in s.items()} for c, s in daily(drop).items()}
    v1_series = {d: (sum(v1[c][d][0] for c in calc.JP5), 0) for d in set.intersection(*(set(v1[c]) for c in calc.JP5))}
    v1_val = legacy_compute(v1_series)[END.isoformat()]["mjpi"]
    clean = {r["obs_date"]: r for r in calc.compute_index(calc.combine(daily(), calc.JP5))}[END.isoformat()]["mjpi"]
    assert v1_val < clean


def test_genuine_zero_volume_is_kept():
    zero = date(2026, 11, 25)
    mut = {"JPUKB": lambda d, r: {**r, "import_container": 0.0, "export_container": 0.0} if d == zero else r}
    series = calc.combine(daily(mut), calc.JP5)
    assert zero in series


def test_missing_row_for_one_port_breaks_only_that_window():
    mut = {"JPNGO": lambda d, r: None if d == date(2026, 12, 1) else r}
    rows = calc.compute_index(calc.combine(daily(mut), calc.JP5))
    assert rows[-1]["obs_date"] == "2026-11-30"


def test_three_year_baseline_required():
    series = calc.combine(daily(start=date(2024, 1, 1)), calc.JP5)
    rows = calc.compute_index(series)
    assert rows[-1]["baseline_years"] == 2 and not rows[-1]["is_official"]
    gate = calc.evaluate_gate(rows, today=TODAY, published=None, max_staleness_days=21)
    assert not gate.publish and gate.reasons == ["baseline_years_2_of_3"]


def test_baseline_year_with_zero_volume_is_not_valid():
    def zero_2023(d, r):
        if date(2023, 11, 1) <= d <= date(2023, 12, 10):
            return {**r, "import_container": 0.0, "export_container": 0.0}
        return r
    mut = {c: zero_2023 for c in calc.JP5}
    rows = calc.compute_index(calc.combine(daily(mut), calc.JP5))
    assert rows[-1]["baseline_years"] == 3 and not rows[-1]["is_official"]


def test_feb_29_uses_feb_28_of_previous_years():
    series = calc.combine(daily(), calc.JP5)
    rows = {r["obs_date"]: r for r in calc.compute_index(series)}
    assert rows["2024-02-29"]["baseline_years"] == 3


def test_gate_staleness_and_monotonic_publication():
    rows = calc.compute_index(calc.combine(daily(), calc.JP5))
    ok = calc.evaluate_gate(rows, today=TODAY, published=None, max_staleness_days=21)
    assert ok.publish and ok.candidate["obs_date"] == END.isoformat()
    stale = calc.evaluate_gate(rows, today=END + timedelta(days=30), published=None, max_staleness_days=21)
    assert not stale.publish and stale.reasons == ["stale_30d_gt_21d"]
    older = calc.evaluate_gate(rows, today=TODAY, published={"obs_date": "2026-12-06"}, max_staleness_days=21)
    assert not older.publish and "older_than_published" in older.reasons
    assert not calc.evaluate_gate([], today=TODAY, published=None, max_staleness_days=21).publish


def test_reproducible_hash_and_rows():
    d1 = daily()
    shuffled = {}
    for c, s in d1.items():
        items = list(s.items())
        random.Random(7).shuffle(items)
        shuffled[c] = dict(items)
    a = calc.combine(d1, calc.JP5)
    b = calc.combine(shuffled, calc.JP5)
    assert calc.input_hash(a) == calc.input_hash(b)
    assert calc.compute_index(a) == calc.compute_index(b)
    changed = dict(a)
    k = max(changed)
    changed[k] = (changed[k][0] + 1, changed[k][1])
    assert calc.input_hash(changed) != calc.input_hash(a)


def test_validation_against_mlit_is_missing_aware():
    series = calc.combine(daily(), calc.JP5)
    thr = []
    for y in range(2019, 2027):
        for m in range(1, 13):
            if (y, m) > (2026, 10):
                continue
            for c in calc.JP5:
                thr.append({"port_code": c, "year": y, "month": m, "teu": 1000.0 + y + m})
    v = calc.validate_against_mlit(series, thr, calc.JP5, "JP5")
    assert v["n_months"] > 12 and v["mape_nowcast"] is not None
    assert calc.validate_against_mlit(series, [], calc.JP5, "JP5")["details"]["note"] == "insufficient_overlap"


# ── MPCI PortWatch index ─────────────────────────────────────────────────
S = Settings()


def mrows(mutate=None, start=date(2025, 10, 1), end=END):
    return rows_for("JPTYO", start=start, end=end, mutate=mutate)


def test_mpci_complete_windows_eligible():
    res = calculate(mrows(), today=TODAY, settings=S)
    assert res.eligible and res.status == "ok" and res.data_through == END
    assert 0 <= res.values["portwatch_historic_index"] <= 100
    assert res.values["mpci_period_start"] == (END - timedelta(days=13)).isoformat()
    assert res.values["mpci_previous_end"] == (END - timedelta(days=14)).isoformat()


def test_mpci_hole_in_window_holds_index():
    res = calculate(mrows(lambda d, r: None if d == END - timedelta(days=20) else r), today=TODAY, settings=S)
    assert not res.eligible and res.status == "incomplete_window" and res.window_missing_days == 1


def test_mpci_no_fallback_to_total_calls():
    res = calculate(mrows(lambda d, r: {**r, "portcalls_container": None} if d == END - timedelta(days=3) else r),
                    today=TODAY, settings=S)
    assert not res.eligible and res.status == "incomplete_window"


def test_mpci_stale():
    res = calculate(mrows(end=END - timedelta(days=40)), today=TODAY, settings=S)
    assert not res.eligible and res.status == "stale"


def test_mpci_no_data():
    assert calculate([], today=TODAY, settings=S).status == "no_data"


@pytest.mark.parametrize("value", [0, 0.0])
def test_mpci_zero_calls_are_values(value):
    res = calculate(mrows(lambda d, r: {**r, "portcalls_container": value} if d == END else r), today=TODAY, settings=S)
    assert res.eligible
