"""Observation-date normalization.

PortWatch (ArcGIS) can hand back the same field in three shapes depending on
the layer's field type and client: epoch milliseconds (esriFieldTypeDate),
an ISO date ("2026-12-04", esriFieldTypeDateOnly) or an ISO timestamp. The
database stores plain DATE values, so every path goes through
``normalize_obs_date``.

Rules
  * epoch values are milliseconds since 1970-01-01 UTC and map to the UTC date
  * ISO timestamps with an offset are converted to UTC first; naive
    timestamps are taken at face value
  * anything outside 1990-01-01..2100-12-31 is rejected (catches seconds
    passed as milliseconds and similar unit mistakes)
"""

from __future__ import annotations

import math
import re
from datetime import date, datetime, timedelta, timezone

MIN_DATE = date(1990, 1, 1)
MAX_DATE = date(2100, 12, 31)
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_NUMERIC = re.compile(r"[+-]?\d+(\.\d+)?")
_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")


class InvalidDate(ValueError):
    pass


def normalize_obs_date(value) -> date:
    if value is None or isinstance(value, bool):
        raise InvalidDate(f"unsupported date value: {value!r}")
    if isinstance(value, datetime):
        result = _from_datetime(value)
    elif isinstance(value, date):
        result = value
    elif isinstance(value, (int, float)):
        result = _from_epoch_ms(float(value))
    elif isinstance(value, str):
        result = _from_string(value.strip())
    else:
        raise InvalidDate(f"unsupported date type: {type(value).__name__}")
    if not (MIN_DATE <= result <= MAX_DATE):
        raise InvalidDate(f"date out of range: {result.isoformat()} (from {value!r})")
    return result


def _from_epoch_ms(ms: float) -> date:
    if not math.isfinite(ms):
        raise InvalidDate(f"non-finite epoch value: {ms!r}")
    try:
        return (_EPOCH + timedelta(milliseconds=ms)).date()
    except OverflowError as exc:
        raise InvalidDate(f"epoch value out of range: {ms!r}") from exc


def _from_datetime(value: datetime) -> date:
    if value.tzinfo is not None and value.utcoffset() is not None:
        return value.astimezone(timezone.utc).date()
    return value.date()


def _from_string(text: str) -> date:
    if not text:
        raise InvalidDate("empty date string")
    if _NUMERIC.fullmatch(text):
        return _from_epoch_ms(float(text))
    if _ISO_DATE.fullmatch(text):
        try:
            return date.fromisoformat(text)
        except ValueError as exc:
            raise InvalidDate(f"invalid ISO date: {text!r}") from exc
    candidate = text.replace(" ", "T", 1) if "T" not in text else text
    if candidate.endswith(("Z", "z")):
        candidate = candidate[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(candidate)
    except ValueError as exc:
        raise InvalidDate(f"invalid ISO timestamp: {text!r}") from exc
    return _from_datetime(parsed)


def daterange(start: date, end: date):
    """Inclusive date iterator."""
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)
