"""
scripts/fetch_portwatch_ports.py — MPCI 의 PortWatch 역사지수 계산 (DB 전용, 외부 호출 없음)

수집은 scripts/collect_portwatch.py 가 한다. 이 스크립트는 저장된 일별 데이터만 읽어
항만별 PortWatch 역사지수와 final_mpci 를 갱신한다.

  * 현재·직전 14일 창이 모두 채워지고, 최신 데이터가 기준 일수 이내일 때만 갱신
  * 조건 미달이면 지수 값은 그대로 두고(마지막 정상값 유지) 품질 상태만 기록
  * 검증된 매핑(LOCODE 정확 일치 또는 수동 지정)의 portid 데이터만 사용
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from api.mpci_core import combine_final_mpci  # noqa: E402
from portwatch.collect import mpci_watchlist  # noqa: E402
from portwatch.config import ConfigError, Settings  # noqa: E402
from portwatch.manual_map import ALIASES  # noqa: E402
from portwatch.mapping import VERIFIED_METHODS, normalize_code  # noqa: E402
from portwatch.mpci_index import calculate  # noqa: E402
from portwatch.runtime import (EXIT_FATAL, EXIT_LOCKED, EXIT_OK, Lease, LockLost,  # noqa: E402
                               LockNotAcquired, default_holder, now_iso, write_report)
from portwatch.store import SupabaseStore, create_supabase_client  # noqa: E402

JOB = "mpci_portwatch_index"
log = logging.getLogger("mpci_portwatch_index")


def compute_updates(store, settings: Settings, today, watch) -> tuple[list[tuple[str, dict]], dict]:
    snapshots = [s for s in store.snapshot_ports()
                 if watch is None or normalize_code(s["port_code"]) in watch]
    port_map = store.load_port_map()
    verified = {c: m for c, m in port_map.items()
                if m.get("is_active") and m.get("match_method") in VERIFIED_METHODS}
    codes = sorted(normalize_code(s["port_code"]) for s in snapshots if normalize_code(s["port_code"]) in verified)
    daily = store.load_daily(codes, today - timedelta(days=settings.mpci_lookback_days),
                             "recorded_date,portwatch_portid,portcalls_container")
    stamp = now_iso()
    updates, counts, ports = [], {}, {}
    for snap in snapshots:
        code = normalize_code(snap["port_code"])
        quality = {"portwatch_checked_at": stamp}
        mapping = verified.get(code)
        if not mapping:
            label = f"alias:{ALIASES[code]}" if code in ALIASES else "unmapped"
            quality["portwatch_quality_status"] = label
            updates.append((snap["port_code"], quality))
            key = "alias" if code in ALIASES else "unmapped"
            counts[key] = counts.get(key, 0) + 1
            ports[code] = {"status": label}
            continue
        pid = str(mapping["portwatch_portid"])
        rows = [r for r in daily.get(code, []) if str(r.get("portwatch_portid")) == pid]
        res = calculate(rows, today=today, settings=settings)
        quality.update({
            "portwatch_quality_status": res.status,
            "portwatch_data_through": res.data_through.isoformat() if res.data_through else None,
            "portwatch_window_missing_days": res.window_missing_days,
        })
        data = dict(quality)
        if res.eligible:
            v = res.values
            final, confidence = combine_final_mpci(snap.get("econdb_current_index"), v["portwatch_historic_index"],
                                                   snap.get("ais_wait_index"))
            data.update(v)
            data.update({
                "portwatch_portid": pid,
                "portwatch_updated_at": stamp,
                "historic_percentile_index": v["portwatch_historic_index"],
                "trend_change_index": v["portwatch_trend_index"],
                "mpci_history_days": v["portwatch_history_days"],
                "mpci_delta_pct_prev": v["portwatch_activity_delta_pct"],
            })
            if final is not None:
                data["final_mpci"] = final
                data["mpci_confidence"] = confidence
        updates.append((snap["port_code"], data))
        counts[res.status] = counts.get(res.status, 0) + 1
        ports[code] = {"status": res.status, "data_through": quality["portwatch_data_through"],
                       "window_missing_days": res.window_missing_days,
                       "historic_index": res.values["portwatch_historic_index"] if res.eligible else None,
                       "kept_last_known_good": not res.eligible,
                       "previous_historic_index": snap.get("portwatch_historic_index")}
    return updates, {"headline": {"ports": len(snapshots), **counts}, "ports": ports}


def main(*, store=None, today=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    try:
        settings = Settings.from_env()
    except ConfigError as exc:
        log.error("configuration error: %s", exc)
        return EXIT_FATAL
    today = today or datetime.now(timezone.utc).date()
    try:
        store = store or SupabaseStore(create_supabase_client())
    except Exception:
        log.exception("cannot create database client")
        return EXIT_FATAL
    holder = default_holder()
    lease = Lease(store, settings.lock_ttl_seconds, holder=holder)
    try:
        lease.acquire()
    except LockNotAcquired as exc:
        log.error("%s; exiting without changes", exc)
        return EXIT_LOCKED
    run_id = None
    try:
        run_id = store.start_run(JOB, holder)
    except Exception:
        log.exception("could not record run start (continuing)")
    status, code, report = "failed", EXIT_FATAL, {"headline": {"status": "failed"}}
    try:
        updates, report = compute_updates(store, settings, today,
                                          mpci_watchlist(os.getenv("PORTWATCH_WATCHLIST") or os.getenv("ECONDB_WATCHLIST")))
        failed = []
        for port_code, data in updates:
            lease.renew()
            try:
                store.update_snapshot(port_code, data)
            except Exception as exc:
                log.exception("snapshot update failed for %s", port_code)
                failed.append({"port": port_code, "error": f"{type(exc).__name__}: {exc}"[:300]})
        report["write_failures"] = failed
        status = "partial" if failed else "ok"
        report["headline"]["status"] = status
        code = EXIT_OK
    except LockLost as exc:
        log.error("%s", exc)
        status, code = "lock_lost", EXIT_LOCKED
    except Exception:
        log.exception("MPCI PortWatch index aborted")
    finally:
        try:
            store.finish_run(run_id, status, report)
        except Exception:
            log.exception("could not record run result")
        write_report(JOB, report)
        lease.release()
    log.info("MPCI PortWatch index %s: %s", status, report.get("headline"))
    return code


if __name__ == "__main__":
    sys.exit(main())
