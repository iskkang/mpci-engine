"""Row-level validation of PortWatch daily features before they are stored.

A row is rejected (never written) when its date is unusable, it belongs to a
different port, or any metric is negative, non-finite, non-numeric, or a
fractional call count. Null metrics are kept as NULL: missing is never turned
into zero. Identical duplicates collapse to one row; conflicting duplicates
for the same date are dropped entirely and reported.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date, datetime, timezone

from .dates import InvalidDate, normalize_obs_date

# source attribute -> database column
COUNT_FIELDS = {
    "portcalls": "portcalls",
    "portcalls_container": "portcalls_container",
    "portcalls_dry_bulk": "portcalls_dry_bulk",
    "portcalls_general_cargo": "portcalls_general_cargo",
    "portcalls_roro": "portcalls_roro",
    "portcalls_tanker": "portcalls_tanker",
    "portcalls_cargo": "portcalls_cargo",
}
VOLUME_FIELDS = {
    "import": "import_total",
    "export": "export_total",
    "import_container": "import_container",
    "export_container": "export_container",
}
OUT_FIELDS = ",".join(["date", "portid", *COUNT_FIELDS, *VOLUME_FIELDS])

# A stored day is "complete" for downstream indices only when these are non-null.
REQUIRED_METRICS = ("portcalls_container", "import_container", "export_container")


@dataclass(frozen=True)
class Issue:
    port_code: str
    kind: str
    recorded_date: str | None
    detail: str

    def as_dict(self) -> dict:
        return {"port_code": self.port_code, "kind": self.kind, "date": self.recorded_date, "detail": self.detail}


class _Invalid(Exception):
    pass


def _metric(value, *, integral: bool, name: str):
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise _Invalid(f"{name} is not numeric: {value!r}")
    number = float(value)
    if not math.isfinite(number):
        raise _Invalid(f"{name} is not finite: {value!r}")
    if number < 0:
        raise _Invalid(f"{name} is negative: {value!r}")
    if integral:
        if number != int(number):
            raise _Invalid(f"{name} is fractional: {value!r}")
        return int(number)
    return number


def validate_features(
    features: list,
    *,
    port_code: str,
    portid: str,
    start: date,
    end: date,
    today: date,
) -> tuple[dict[date, dict], list[Issue]]:
    """Return ({date: db_row}, issues) for one port and one requested range."""
    issues: list[Issue] = []
    candidates: dict[date, list[dict]] = {}
    stamp = datetime.now(timezone.utc).isoformat()
    for feature in features or []:
        attrs = feature.get("attributes") if isinstance(feature, dict) else None
        if not isinstance(attrs, dict):
            issues.append(Issue(port_code, "malformed_feature", None, repr(feature)[:120]))
            continue
        try:
            obs = normalize_obs_date(attrs.get("date"))
        except InvalidDate as exc:
            issues.append(Issue(port_code, "invalid_date", None, str(exc)))
            continue
        iso = obs.isoformat()
        if obs > today:
            issues.append(Issue(port_code, "future_date", iso, f"today={today.isoformat()}"))
            continue
        if obs < start or obs > end:
            issues.append(Issue(port_code, "out_of_requested_range", iso, f"requested {start}..{end}"))
            continue
        src_portid = attrs.get("portid")
        if src_portid is None or str(src_portid).strip() == "":
            issues.append(Issue(port_code, "missing_portid", iso, ""))
            continue
        if str(src_portid).strip() != str(portid):
            issues.append(Issue(port_code, "portid_mismatch", iso, f"got {src_portid!r}, expected {portid!r}"))
            continue
        try:
            row = {"port_code": port_code, "portwatch_portid": str(portid), "recorded_date": iso}
            for src, col in COUNT_FIELDS.items():
                row[col] = _metric(attrs.get(src), integral=True, name=src)
            for src, col in VOLUME_FIELDS.items():
                row[col] = _metric(attrs.get(src), integral=False, name=src)
        except _Invalid as exc:
            issues.append(Issue(port_code, "invalid_value", iso, str(exc)))
            continue
        row["updated_at"] = stamp
        candidates.setdefault(obs, []).append(row)

    rows: dict[date, dict] = {}
    for obs, group in candidates.items():
        signatures = {_signature(r) for r in group}
        if len(signatures) == 1:
            rows[obs] = group[0]
            if len(group) > 1:
                issues.append(Issue(port_code, "duplicate_identical", obs.isoformat(), f"{len(group)} copies"))
        else:
            issues.append(Issue(port_code, "conflicting_duplicate", obs.isoformat(),
                                f"{len(group)} rows with {len(signatures)} different value sets; date not stored"))
    for obs, row in rows.items():
        nulls = [m for m in REQUIRED_METRICS if row.get(m) is None]
        if nulls:
            issues.append(Issue(port_code, "null_metric", obs.isoformat(), ",".join(nulls)))
    return rows, issues


def _signature(row: dict) -> tuple:
    return tuple(row.get(col) for col in (*COUNT_FIELDS.values(), *VOLUME_FIELDS.values()))


def is_complete(row: dict) -> bool:
    return all(row.get(m) is not None for m in REQUIRED_METRICS)
