"""MJPI (MTL Japan Port Activity Index) - pure calculation and publication gate.

Definition (unchanged from v1)
  headline scope JP5 = Tokyo, Yokohama, Nagoya, Osaka, Kobe
  MJPI = 28-day container volume (import_container + export_container)
         / mean of the same 28-day window in each of the previous 3 years x 100

What changed in v2 (CALC_VERSION)
  * a day counts only if both import_container and export_container are
    present for every port in the scope - missing is never treated as zero
  * a 28-day window must have all 28 days
  * a row is ``is_official`` only with three valid baseline years (each a
    complete 28-day window with volume > 0)
  * publication goes through ``evaluate_gate``; failing the gate keeps the
    last published (last known good) value
"""

from __future__ import annotations

import hashlib
import json
import math
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, timedelta

from .dates import normalize_obs_date

MAJOR6 = ["JPTYO", "JPYOK", "JPKWS", "JPNGO", "JPOSA", "JPUKB"]
EXTRA = ["JPHKT"]
ALL_CODES = MAJOR6 + EXTRA
JP5 = [c for c in MAJOR6 if c != "JPKWS"]
HEADLINE_SCOPE = "JP5"
HISTORY_START = date(2019, 1, 1)
OUTPUT_START = date(2020, 1, 1)
WINDOW = 28
BASE_YEARS = 3
CALC_VERSION = "mjpi_v2_20261209"


def scopes() -> dict[str, list[str]]:
    return {  # headline first so a later scope failure cannot block it
        "JP5": JP5,
        "JP6": MAJOR6,
        "KEIHIN": ["JPTYO", "JPYOK"],
        **{c: [c] for c in ALL_CODES},
    }


def years_ago(d: date, k: int) -> date:
    try:
        return d.replace(year=d.year - k)
    except ValueError:  # 29 Feb -> 28 Feb
        return d.replace(year=d.year - k, day=28)


def port_series(rows: list[dict]) -> dict[date, tuple[float | None, int | None]]:
    out: dict[date, tuple[float | None, int | None]] = {}
    for r in rows:
        d = normalize_obs_date(r["recorded_date"])
        imp, exp = r.get("import_container"), r.get("export_container")
        vol = None if imp is None or exp is None else float(imp) + float(exp)
        calls = r.get("portcalls_container")
        out[d] = (vol, None if calls is None else int(calls))
    return out


def combine(daily: dict[str, dict[date, tuple]], codes: list[str]) -> dict[date, tuple[float, int | None]]:
    """Scope series: only days where *every* port has a non-null volume."""
    if not codes or any(not daily.get(c) for c in codes):
        return {}
    days = set.intersection(*(set(daily[c]) for c in codes))
    out = {}
    for d in sorted(days):
        vols = [daily[c][d][0] for c in codes]
        if any(v is None for v in vols):
            continue
        calls = [daily[c][d][1] for c in codes]
        out[d] = (sum(vols), None if any(x is None for x in calls) else sum(calls))
    return out


def compute_index(series: dict[date, tuple[float, int | None]]) -> list[dict]:
    have = set(series)
    roll: dict[date, tuple[float, int | None]] = {}
    for d in sorted(series):
        window = [d - timedelta(days=i) for i in range(WINDOW)]
        if all(w in have for w in window):
            calls = [series[w][1] for w in window]
            roll[d] = (sum(series[w][0] for w in window), None if any(c is None for c in calls) else sum(calls))
    out = []
    for d in sorted(roll):
        vol, calls = roll[d]
        base = [roll[p][0] for p in (years_ago(d, k) for k in range(1, BASE_YEARS + 1)) if p in roll]
        baseline = sum(base) / len(base) if base else None
        prev = roll.get(years_ago(d, 1))
        official = len(base) == BASE_YEARS and all(b > 0 for b in base)
        out.append({
            "obs_date": d.isoformat(),
            "cont_volume_28d": round(vol, 1),
            "cont_calls_28d": calls,
            "baseline_28d": round(baseline, 1) if baseline is not None else None,
            "mjpi": round(vol / baseline * 100, 1) if baseline else None,
            "yoy_pct": round((vol / prev[0] - 1) * 100, 1) if prev and prev[0] > 0 else None,
            "baseline_years": len(base),
            "window_days": WINDOW,
            "is_official": official,
        })
    return out


def input_hash(series: dict[date, tuple]) -> str:
    canon = [[d.isoformat(), repr(float(v)), c] for d, (v, c) in sorted(series.items())]
    blob = json.dumps({"v": CALC_VERSION, "s": canon}, separators=(",", ":"))
    return hashlib.sha256(blob.encode()).hexdigest()


@dataclass
class GateResult:
    publish: bool
    reasons: list[str] = field(default_factory=list)
    candidate: dict | None = None


def evaluate_gate(rows: list[dict], *, today: date, published: dict | None, max_staleness_days: int) -> GateResult:
    if not rows:
        return GateResult(False, ["no_complete_28d_window"])
    cand = rows[-1]
    reasons = []
    if cand["baseline_years"] < BASE_YEARS:
        reasons.append(f"baseline_years_{cand['baseline_years']}_of_{BASE_YEARS}")
    elif not cand["is_official"]:
        reasons.append("baseline_has_zero_volume_year")
    if cand["mjpi"] is None:
        reasons.append("mjpi_not_computable")
    obs = date.fromisoformat(cand["obs_date"])
    lag = (today - obs).days
    if lag > max_staleness_days:
        reasons.append(f"stale_{lag}d_gt_{max_staleness_days}d")
    if published and published.get("obs_date") and str(published["obs_date"])[:10] > cand["obs_date"]:
        reasons.append("older_than_published")
    return GateResult(not reasons, reasons, cand)


# ── validation against MLIT monthly TEU (unchanged method, missing-aware) ──
def corr(a: list[float], b: list[float]) -> float | None:
    n = len(a)
    if n < 6:
        return None
    ma, mb = sum(a) / n, sum(b) / n
    va = math.sqrt(sum((x - ma) ** 2 for x in a))
    vb = math.sqrt(sum((y - mb) ** 2 for y in b))
    return round(sum((x - ma) * (y - mb) for x, y in zip(a, b)) / (va * vb), 3) if va and vb else None


def validate_against_mlit(series: dict[date, tuple], throughput: list[dict], codes: list[str], scope: str) -> dict:
    pw = defaultdict(float)
    days_in = defaultdict(int)
    for d, (vol, _) in series.items():
        pw[(d.year, d.month)] += vol
        days_in[(d.year, d.month)] += 1
    ml = defaultdict(float)
    cnt = defaultdict(int)
    for r in throughput:
        if r.get("port_code") in codes and r.get("teu") is not None:
            ml[(r["year"], r["month"])] += float(r["teu"])
            cnt[(r["year"], r["month"])] += 1

    def full_month(m):
        nxt = date(m[0] + (m[1] == 12), m[1] % 12 + 1, 1)
        return days_in[m] == (nxt - date(m[0], m[1], 1)).days

    months = sorted(m for m in ml if cnt[m] == len(codes) and m in pw and full_month(m))
    if len(months) < 12:
        return {"scope": scope, "n_months": len(months), "details": {"note": "insufficient_overlap"}}
    lv_pw = [pw[m] for m in months]
    lv_ml = [ml[m] for m in months]
    month_set = set(months)
    yoy = [((pw[m] / pw[(m[0] - 1, m[1])] - 1) * 100, (ml[m] / ml[(m[0] - 1, m[1])] - 1) * 100)
           for m in months if (m[0] - 1, m[1]) in month_set and pw[(m[0] - 1, m[1])] > 0 and ml[(m[0] - 1, m[1])] > 0]
    hits = [1 if (a > 0) == (b > 0) else 0 for a, b in yoy]
    errs, sample = [], []
    for i, m in enumerate(months):
        prior = months[max(0, i - 12):i]
        if len(prior) < 6:
            continue
        ratios = sorted(ml[p] / pw[p] for p in prior if pw[p] > 0)
        if not ratios or ml[m] <= 0:
            continue
        est = pw[m] * ratios[len(ratios) // 2]
        errs.append(abs(est - ml[m]) / ml[m] * 100)
        sample.append({"month": f"{m[0]}-{m[1]:02d}", "mlit_teu": round(ml[m]), "nowcast_teu": round(est)})
    return {
        "scope": scope,
        "n_months": len(months),
        "r_level": corr(lv_pw, lv_ml),
        "r_yoy": corr([a for a, _ in yoy], [b for _, b in yoy]) if len(yoy) >= 6 else None,
        "direction_hit": round(sum(hits) / len(hits), 3) if hits else None,
        "mape_nowcast": round(sum(errs) / len(errs), 2) if errs else None,
        "details": {"months": f"{months[0][0]}-{months[0][1]:02d}..{months[-1][0]}-{months[-1][1]:02d}",
                    "n_yoy": len(yoy), "nowcast_last6": sample[-6:]},
    }
