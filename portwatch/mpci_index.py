"""PortWatch historic activity index for final MPCI (per port).

Metric: daily container port calls (``portcalls_container``). Unlike v1 a
missing container count is *not* replaced by total port calls - mixing two
metrics inside one series distorts the trend - the day is simply missing.

Eligibility (all required, otherwise the last known good index is kept)
  * current 14-day window and previous 14-day window complete
  * newest complete day no older than ``mpci_max_staleness_days``
The 1-year percentile uses only complete 14-day windows.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

from .config import Settings
from .dates import InvalidDate, normalize_obs_date

MIN_PERCENTILE_WINDOWS = 30


def clamp(v: float, lo: float, hi: float) -> float:
    return max(lo, min(v, hi))


@dataclass
class IndexResult:
    eligible: bool
    status: str                     # ok | incomplete_window | stale | no_data
    data_through: date | None
    window_missing_days: int
    values: dict | None


def series_from_rows(rows: list[dict]) -> dict[date, float]:
    out: dict[date, float] = {}
    for r in rows:
        v = r.get("portcalls_container")
        if v is None:
            continue
        try:
            out[normalize_obs_date(r["recorded_date"])] = float(v)
        except (InvalidDate, TypeError, ValueError):
            continue
    return out


def calculate(rows: list[dict], *, today: date, settings: Settings) -> IndexResult:
    period = settings.mpci_period_days
    series = series_from_rows(rows)
    if not series:
        return IndexResult(False, "no_data", None, period * 2, None)
    end = max(series)
    cur = [end - timedelta(days=i) for i in range(period)]
    prev = [end - timedelta(days=period + i) for i in range(period)]
    missing = sum(1 for d in cur + prev if d not in series)
    lag = (today - end).days
    if missing:
        return IndexResult(False, "incomplete_window", end, missing, None)
    if lag > settings.mpci_max_staleness_days:
        return IndexResult(False, "stale", end, 0, None)

    current_avg = sum(series[d] for d in cur) / period
    previous_avg = sum(series[d] for d in prev) / period

    rolling: list[float] = []
    d = end - timedelta(days=365)
    while d <= end:
        window = [d - timedelta(days=i) for i in range(period)]
        if all(w in series for w in window):
            rolling.append(sum(series[w] for w in window) / period)
        d += timedelta(days=1)
    percentile = None
    if len(rolling) >= MIN_PERCENTILE_WINDOWS:
        percentile = round(sum(1 for v in rolling if v <= current_avg) / len(rolling) * 100, 1)

    delta_pct = None
    trend = 50.0
    if previous_avg > 0:
        delta_pct = current_avg / previous_avg - 1.0
        trend = clamp(50.0 + delta_pct * 100.0, 0.0, 100.0)
    historic = trend if percentile is None else percentile * 0.70 + trend * 0.30
    first = min(series)
    values = {
        "portwatch_history_days": (end - first).days + 1,
        "portwatch_recent_activity": round(current_avg, 2),
        "portwatch_previous_activity": round(previous_avg, 2),
        "portwatch_activity_percentile": percentile,
        "portwatch_trend_index": round(trend, 1),
        "portwatch_historic_index": round(clamp(historic, 0.0, 100.0), 1),
        "portwatch_activity_delta_pct": round(delta_pct, 4) if delta_pct is not None else None,
        "mpci_period_start": cur[-1].isoformat(),
        "mpci_period_end": end.isoformat(),
        "mpci_previous_start": prev[-1].isoformat(),
        "mpci_previous_end": prev[0].isoformat(),
    }
    return IndexResult(True, "ok", end, 0, values)
