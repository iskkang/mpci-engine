"""Decide which date ranges to request for one port.

Inputs are what the database already holds. Output is a short list of
ranges:

  * ``initial``       nothing stored yet -> the whole required window
  * ``tail``          the most recent ``tail_refresh_days`` up to today
                      (new days + PortWatch revisions of recent days)
  * ``leading_gap``   required history that starts before the first stored day
  * ``interior_gap``  holes (missing rows or rows with null key metrics)

Gap dates that were requested recently and still came back empty are on
cooldown so a permanent source hole is not re-requested every day. Gap
ranges are merged when close together and capped per port; whatever is left
over is reported as deferred and picked up on the next run.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

from .config import Settings
from .dates import daterange


@dataclass(frozen=True)
class FetchRange:
    start: date
    end: date
    reason: str

    @property
    def days(self) -> int:
        return (self.end - self.start).days + 1


@dataclass
class Plan:
    ranges: list[FetchRange]
    missing_dates: list[date]          # incomplete dates before the tail, cooldown ignored
    deferred_dates: list[date]         # incomplete dates not requested this run
    cooled_dates: list[date]           # skipped because of cooldown


def plan_ranges(
    *,
    required_start: date,
    today: date,
    present: set[date],
    complete: set[date],
    last_checked: dict[date, date],
    settings: Settings,
) -> Plan:
    if required_start > today:
        return Plan([], [], [], [])
    in_window = {d for d in present if required_start <= d <= today}
    if not in_window:
        return Plan([FetchRange(required_start, today, "initial")], [], [], [])

    latest = max(in_window)
    tail_start = max(required_start, latest - timedelta(days=settings.tail_refresh_days - 1))
    ranges = [FetchRange(tail_start, today, "tail")]

    first = min(in_window)
    missing, cooled, eligible = [], [], []
    for d in daterange(required_start, tail_start - timedelta(days=1)):
        if d in complete:
            continue
        missing.append(d)
        checked = last_checked.get(d)
        if checked is not None and (today - checked).days < settings.gap_cooldown_days:
            cooled.append(d)
        else:
            eligible.append(d)

    gap_ranges: list[FetchRange] = []
    for d in eligible:
        if gap_ranges and (d - gap_ranges[-1].end).days <= settings.gap_merge_days:
            last = gap_ranges[-1]
            gap_ranges[-1] = FetchRange(last.start, d, last.reason)
        else:
            gap_ranges.append(FetchRange(d, d, "leading_gap" if d < first else "interior_gap"))

    # Newest gaps first: they matter for the current index; old ones still
    # get recovered on later runs.
    gap_ranges.sort(key=lambda r: r.end, reverse=True)
    chosen = gap_ranges[: settings.max_gap_ranges_per_port]
    deferred: list[date] = []
    for r in gap_ranges[settings.max_gap_ranges_per_port:]:
        deferred.extend(d for d in eligible if r.start <= d <= r.end)

    # A gap range touching the tail is folded into it.
    final: list[FetchRange] = []
    for r in chosen:
        if (ranges[0].start - r.end).days <= 1:
            ranges[0] = FetchRange(r.start, ranges[0].end, "tail")
        else:
            final.append(r)
    ranges.extend(sorted(final, key=lambda r: r.start))
    return Plan(ranges, missing, sorted(deferred), cooled)
