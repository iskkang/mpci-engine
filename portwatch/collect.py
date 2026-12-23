"""One PortWatch collection run for the union of MPCI and MJPI ports.

Each port is fetched once with the longest history any consumer needs
(MJPI ports back to 2019-01-01, MPCI ports ``mpci_lookback_days``). MJPI's
required ports are collected first so a later global failure (rate limit,
open circuit) cannot starve the Japanese index.

A failure on one port never aborts the run. Results are recorded per port in
``portwatch_port_status`` and summarized in the run report; downstream index
jobs decide eligibility from the stored data, not from this run's exit code.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone

from . import mjpi_calc
from .client import PortWatchClient, PortWatchError
from .config import Settings
from .dates import daterange, normalize_obs_date
from .manual_map import ALIASES, REVIEWED_PORT_MAP
from .mapping import Resolution, normalize_code, parse_manual_map, resolve_from_catalog, resolve_from_stored
from .planning import plan_ranges
from .runtime import LockLost
from .validation import OUT_FIELDS, is_complete, validate_features

log = logging.getLogger("portwatch.collect")

DEFAULT_MPCI_WATCHLIST = {
    "USLAX", "USLGB", "USNYC", "USSAV", "CAVAN",
    "CNSHA", "CNNGB", "CNQIN", "CNYTN", "HKHKG",
    "SGSIN", "MYTPP", "MYPKG", "THLCH", "VNTOT", "PHMNL",
    "KRPUS", "JPTYO", "JPYOK", "JPNGO",
    "NLRTM", "BEANR", "DEHAM", "GBFXT", "FRLEH", "ESVLC", "ITGOA",
    "INNSA", "INMUN", "LKCMB", "AEJEA", "OMSLL",
    "BRSSZ", "MXZLO", "ZADUR", "EGPSD",
}
DAILY_COLUMNS = "recorded_date,portwatch_portid,portcalls_container,import_container,export_container"


def mpci_watchlist(raw: str | None) -> set[str] | None:
    raw = (raw or "").strip()
    if raw.upper() == "ALL":
        return None
    if raw:
        return {normalize_code(p) for p in raw.split(",") if p.strip()}
    return set(DEFAULT_MPCI_WATCHLIST)


def effective_manual_map(raw: str | None) -> dict[str, str]:
    """Reviewed in-code mappings, overridden by the PORTWATCH_PORT_MAP secret."""
    return {**REVIEWED_PORT_MAP, **parse_manual_map(raw)}


@dataclass
class Target:
    port_code: str
    required_start: date
    consumers: list[str]
    priority: int


def build_targets(mpci_codes: list[str], today: date, settings: Settings) -> list[Target]:
    targets: dict[str, Target] = {}
    mpci_start = today - timedelta(days=settings.mpci_lookback_days)
    for code in mjpi_calc.ALL_CODES:
        targets[code] = Target(code, mjpi_calc.HISTORY_START, ["mjpi"], 0 if code in mjpi_calc.JP5 else 1)
    for code in mpci_codes:
        if code in targets:
            t = targets[code]
            t.consumers.append("mpci")
            t.required_start = min(t.required_start, mpci_start)
        else:
            targets[code] = Target(code, mpci_start, ["mpci"], 2)
    return sorted(targets.values(), key=lambda t: (t.priority, t.port_code))


@dataclass
class PortOutcome:
    port_code: str
    status: str = "pending"          # ok | partial | failed | unmapped | ambiguous | conflict | rejected | mapping_conflict | skipped
    portid: str | None = None
    error_kind: str | None = None
    error: str | None = None
    requests: int = 0
    retries: int = 0
    rows_fetched: int = 0
    rows_written: int = 0
    ranges: list = field(default_factory=list)
    issues: list = field(default_factory=list)
    data_through: date | None = None
    coverage_pct: float | None = None
    missing_days: int = 0
    missing_recent_28d: int = 0
    deferred_days: int = 0
    succeeded_at: str | None = None


def _iso_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def resolve_mappings(store, client: PortWatchClient, targets: list[Target], settings: Settings,
                     manual_raw: str | None, status_rows: dict, today: date) -> tuple[dict[str, Resolution], bool]:
    codes = [t.port_code for t in targets]
    manual = effective_manual_map(manual_raw)
    stored = store.load_port_map()
    resolved = resolve_from_stored(codes, stored, manual)
    refresh_before = today - timedelta(days=settings.catalog_refresh_days)

    def checked_recently(code):
        raw = (status_rows.get(code) or {}).get("catalog_checked_at")
        return bool(raw) and normalize_obs_date(str(raw)[:10]) > refresh_before

    stale_maps = any(
        normalize_obs_date(str(stored[c].get("updated_at") or "1990-01-01")[:10]) <= refresh_before
        for c, r in resolved.items() if r.status == "mapped" and c in stored
    )
    need = [c for c in codes if c not in resolved and not checked_recently(c)]
    if not need and not stale_maps:
        for c in codes:
            if c not in resolved:
                prev = status_rows.get(c) or {}
                resolved[c] = Resolution(c, prev.get("last_status") if prev.get("last_status") in
                                         ("unmapped", "ambiguous", "conflict", "rejected") else "unmapped",
                                         reason=prev.get("last_error") or "not in catalog at last check")
        return resolved, False

    features = client.query_all(settings.catalog_url, {
        "where": "1=1", "outFields": "portid,portname,fullname,country,ISO3,LOCODE",
        "orderByFields": "portid",
    }, label="catalog")
    catalog = [f.get("attributes") or {} for f in features if isinstance(f, dict)]
    fresh = resolve_from_catalog(codes, catalog, manual)
    # A verified mapping that changed portid must be reviewed by a human: the
    # stored series would silently switch ports otherwise.
    for code, res in fresh.items():
        old = stored.get(code)
        if res.status == "mapped" and res.method != "manual" and old and old.get("is_active") \
                and old.get("match_method") in ("locode", "manual") and str(old.get("portwatch_portid")) != res.portid:
            fresh[code] = Resolution(code, "conflict",
                                     reason=f"catalog now maps to {res.portid}, stored {old.get('portwatch_portid')}")
    mapped_rows = [r.map_row() for r in fresh.values() if r.status == "mapped"]
    if mapped_rows:
        store.upsert_port_map(mapped_rows)
    for code, res in fresh.items():
        old = stored.get(code)
        if res.status != "mapped" and old and old.get("is_active") and old.get("match_method") not in ("locode", "manual"):
            store.deactivate_port_map(code)  # retire unverified (fuzzy) legacy mappings
    return fresh, True


def collect_port(store, client: PortWatchClient, target: Target, res: Resolution, settings: Settings,
                 today: date, lease) -> PortOutcome:
    out = PortOutcome(target.port_code, portid=res.portid)
    before = client.stats.requests_sent, client.stats.retries
    try:
        existing = store.load_daily([target.port_code], target.required_start, DAILY_COLUMNS).get(target.port_code, [])
        other = {str(r.get("portwatch_portid")) for r in existing} - {res.portid}
        if other:
            if res.method == "manual":
                # Human-reviewed remap: old-portid rows are ignored here and overwritten inside the
                # required window; every index filters by the mapped portid.
                out.issues.append({"port_code": target.port_code, "kind": "superseded_portid", "date": None,
                                   "detail": f"{sum(str(r.get('portwatch_portid')) in other for r in existing)} rows "
                                             f"under {sorted(other)} replaced by {res.portid}"})
                existing = [r for r in existing if str(r.get("portwatch_portid")) == res.portid]
            else:
                out.status, out.error_kind = "mapping_conflict", "mapping_conflict"
                out.error = f"stored rows use portid {sorted(other)}, mapping says {res.portid}; manual migration required"
                return out
        present, complete = set(), set()
        for r in existing:
            d = normalize_obs_date(r["recorded_date"])
            present.add(d)
            if is_complete(r):
                complete.add(d)
        last_checked = store.load_missing(target.port_code)
        plan = plan_ranges(required_start=target.required_start, today=today, present=present,
                           complete=complete, last_checked=last_checked, settings=settings)
        out.deferred_days = len(plan.deferred_dates)

        fetched: dict[date, dict] = {}
        requested: list = []
        api_error: PortWatchError | None = None
        for rng in plan.ranges:
            where = (f"portid='{res.portid}' AND date >= '{rng.start.isoformat()}'"
                     f" AND date <= '{rng.end.isoformat()}'")
            try:
                features = client.query_all(settings.daily_url, {
                    "where": where, "outFields": OUT_FIELDS, "orderByFields": "date ASC",
                }, label=f"daily:{rng.reason}")
            except PortWatchError as exc:
                api_error = exc
                break
            rows, issues = validate_features(features, port_code=target.port_code, portid=res.portid,
                                             start=rng.start, end=rng.end, today=today)
            out.issues.extend(i.as_dict() for i in issues)
            out.rows_fetched += len(features)
            fetched.update(rows)
            requested.append(rng)
            out.ranges.append({"start": rng.start.isoformat(), "end": rng.end.isoformat(),
                               "reason": rng.reason, "features": len(features), "valid_rows": len(rows)})

        if fetched:
            lease.renew()
            out.rows_written = store.upsert_daily([fetched[d] for d in sorted(fetched)])

        # Gap bookkeeping for requested ranges that are outside the always-refreshed tail.
        now_complete = complete | {d for d, r in fetched.items() if is_complete(r)}
        # Days after the newest day PortWatch has published are "not yet available", not gaps.
        latest_known = max(present | set(fetched), default=None)
        still_missing, recovered = [], []
        for rng in requested:
            if rng.reason == "tail" or latest_known is None:
                continue
            for d in daterange(rng.start, min(rng.end, latest_known)):
                (recovered if d in now_complete else still_missing).append(d)
        recovered = [d for d in recovered if d in last_checked]
        if still_missing:
            store.upsert_missing([{
                "port_code": target.port_code, "recorded_date": d.isoformat(), "last_checked": today.isoformat(),
                "attempts": 1, "reason": "absent_or_null_in_source",
            } for d in still_missing])
        if recovered:
            store.delete_missing(target.port_code, recovered)

        _coverage(out, target, now_complete, today, settings)
        if api_error is not None:
            out.status = "partial" if fetched else "failed"
            out.error_kind, out.error = api_error.kind, str(api_error)[:500]
        elif not (present | set(fetched)):
            out.status, out.error_kind = "no_data", "no_source_data"
            out.error = "PortWatch returned no rows for the required window"
        else:
            out.status = "ok"
            out.succeeded_at = _iso_now()
    except LockLost:
        raise
    except Exception as exc:  # DB failure or unexpected bug: isolate to this port
        log.exception("port %s failed", target.port_code)
        out.status = "failed"
        out.error_kind = "db_or_internal"
        out.error = f"{type(exc).__name__}: {exc}"[:500]
    finally:
        out.requests = client.stats.requests_sent - before[0]
        out.retries = client.stats.retries - before[1]
    return out


def _coverage(out: PortOutcome, target: Target, complete: set[date], today: date, settings: Settings) -> None:
    usable = [d for d in complete if target.required_start <= d <= today]
    if not usable:
        out.data_through, out.coverage_pct = None, 0.0
        out.missing_days = (today - target.required_start).days + 1
        return
    through = max(usable)
    window = (through - target.required_start).days + 1
    have = sum(1 for d in complete if target.required_start <= d <= through)
    out.data_through = through
    out.missing_days = max(0, window - have)
    out.coverage_pct = round(have / window * 100, 2) if window > 0 else 0.0
    recent_start = through - timedelta(days=27)
    out.missing_recent_28d = sum(1 for d in daterange(recent_start, through) if d not in complete)


def status_row(o: PortOutcome, target: Target, prev: dict | None, catalog_checked: bool, run_key: str) -> dict:
    prev = prev or {}
    measured = o.coverage_pct is not None
    return {
        "port_code": o.port_code,
        "portwatch_portid": o.portid,
        "consumers": ",".join(sorted(target.consumers)),
        "required_start": target.required_start.isoformat(),
        "last_status": o.status,
        "last_error_kind": o.error_kind,
        "last_error": o.error,
        "last_attempt_at": _iso_now(),
        "last_success_at": o.succeeded_at or prev.get("last_success_at"),
        "data_through": o.data_through.isoformat() if o.data_through else prev.get("data_through"),
        "coverage_pct": o.coverage_pct if measured else prev.get("coverage_pct"),
        "missing_days": o.missing_days if measured else prev.get("missing_days"),
        "missing_recent_28d": o.missing_recent_28d if measured else prev.get("missing_recent_28d"),
        "deferred_days": o.deferred_days,
        "last_requests": o.requests,
        "last_retries": o.retries,
        "last_rows_written": o.rows_written,
        "last_issue_count": len(o.issues),
        "catalog_checked_at": _iso_now() if catalog_checked else prev.get("catalog_checked_at"),
        "last_run_key": run_key,
    }


def run_collection(store, client: PortWatchClient, *, settings: Settings, today: date, lease,
                   manual_map: str | None, mpci_watch: set[str] | None, run_key: str) -> dict:
    snapshots = store.snapshot_ports()
    mpci_codes = sorted({normalize_code(r["port_code"]) for r in snapshots
                         if mpci_watch is None or normalize_code(r["port_code"]) in mpci_watch})
    targets = build_targets(mpci_codes, today, settings)
    status_rows = store.load_port_status()

    outcomes: list[PortOutcome] = []
    catalog_checked = False
    try:
        resolutions, catalog_checked = resolve_mappings(store, client, targets, settings, manual_map, status_rows, today)
    except PortWatchError as exc:
        log.error("catalog request failed (%s); continuing with stored verified mappings only", exc)
        resolutions = resolve_from_stored([t.port_code for t in targets], store.load_port_map(),
                                          effective_manual_map(manual_map))

    for target in targets:
        res = resolutions.get(target.port_code) or Resolution(target.port_code, "unmapped", reason="catalog unavailable")
        if target.port_code in ALIASES:
            o = PortOutcome(target.port_code, status="alias", error_kind="alias",
                            error=f"covered by {ALIASES[target.port_code]} (same PortWatch port); not collected separately")
        elif res.status != "mapped":
            o = PortOutcome(target.port_code, status=res.status, error_kind="mapping", error=res.reason)
        elif not client.wait_for_probe():
            o = PortOutcome(target.port_code, status="failed", portid=res.portid,
                            error_kind="not_attempted",
                            error=("circuit open" if client.circuit_open else "time budget exhausted")
                            + "; port not attempted this run")
            prev_through = (status_rows.get(target.port_code) or {}).get("data_through")
            if prev_through:
                try:
                    o.data_through = normalize_obs_date(prev_through)
                except Exception:  # unreadable stored value: leave unknown
                    pass
        else:
            o = collect_port(store, client, target, res, settings, today, lease)
        outcomes.append(o)
        log.info("port %-6s %-16s portid=%s rows=%d written=%d through=%s cov=%s%% missing=%d req=%d retry=%d %s",
                 o.port_code, o.status, o.portid, o.rows_fetched, o.rows_written, o.data_through,
                 o.coverage_pct, o.missing_days, o.requests, o.retries, o.error or "")
        try:
            lease.renew()
            store.upsert_port_status([status_row(o, target, status_rows.get(o.port_code),
                                                 catalog_checked and o.status != "mapping_conflict", run_key)])
        except LockLost:
            raise
        except Exception:
            log.exception("could not record status for %s", o.port_code)

    report = summarize(outcomes, targets, client)
    report["headline"]["as_of"] = today.isoformat()
    return report


COLLECTION_FAILURES = ("failed", "partial", "mapping_conflict", "no_data")
CONFIG_ISSUES = ("unmapped", "ambiguous", "conflict", "rejected")


def summarize(outcomes: list[PortOutcome], targets: list[Target], client: PortWatchClient) -> dict:
    by = {t.port_code: t for t in targets}
    failed = [o for o in outcomes if o.status in COLLECTION_FAILURES]
    config = [o for o in outcomes if o.status in CONFIG_ISSUES]
    jp5 = {o.port_code: o.status for o in outcomes if o.port_code in mjpi_calc.JP5}
    headline = {
        "targets": len(outcomes),
        "ok": sum(o.status == "ok" for o in outcomes),
        "collection_failures": len(failed),
        "configuration_issues": len(config),
        "jp5_all_ok": all(s == "ok" for s in jp5.values()) and len(jp5) == len(mjpi_calc.JP5),
        "requests_sent": client.stats.requests_sent,
        "retries": client.stats.retries,
        "rate_limited": client.stats.rate_limited_http + client.stats.rate_limited_json,
        "circuit_open": client.circuit_open,
        "elapsed_seconds": round(client.elapsed(), 1),
    }
    return {
        "headline": headline,
        "failed_ports": [{"port": o.port_code, "status": o.status, "kind": o.error_kind, "error": o.error,
                          "consumers": by[o.port_code].consumers,
                          "data_through": o.data_through.isoformat() if o.data_through else None} for o in failed],
        "configuration_issues": [{"port": o.port_code, "status": o.status, "reason": o.error} for o in config],
        "jp5_status": jp5,
        "request_stats": client.stats.as_dict(),
        "ports": [{
            "port": o.port_code, "status": o.status, "portid": o.portid,
            "consumers": by[o.port_code].consumers, "required_start": by[o.port_code].required_start.isoformat(),
            "data_through": o.data_through.isoformat() if o.data_through else None,
            "coverage_pct": o.coverage_pct, "missing_days": o.missing_days,
            "missing_recent_28d": o.missing_recent_28d, "deferred_days": o.deferred_days,
            "rows_fetched": o.rows_fetched, "rows_written": o.rows_written,
            "requests": o.requests, "retries": o.retries, "ranges": o.ranges,
            "issues": o.issues[:20], "issue_count": len(o.issues), "error": o.error,
        } for o in outcomes],
    }
