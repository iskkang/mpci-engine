"""
scripts/collect_portwatch.py — PortWatch 일별 데이터 단일 수집 (MPCI + MJPI 공용)

  * MPCI 감시 항만과 MJPI 일본 항만을 한 번에, 항만당 한 번만 수집한다.
  * 이미 저장된 데이터는 다시 받지 않는다 (최근 45일 재확인 + 누락 구간 복구만).
  * 한 항만 실패가 전체를 멈추지 않는다. 결과는 portwatch_port_status / mpci_pipeline_runs 에 남는다.

종료 코드
  0   수집 완료 (일부 항만 실패 포함 — 실패 내역은 리포트와 GITHUB_OUTPUT 에 기록)
  1   설정 오류 / DB 접근 불가 등 치명적 오류
  75  다른 실행이 잠금을 보유 중 → 쓰기 없이 종료
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from portwatch.client import PortWatchClient  # noqa: E402
from portwatch.collect import mpci_watchlist, run_collection  # noqa: E402
from portwatch.config import ConfigError, Settings  # noqa: E402
from portwatch.runtime import (EXIT_FATAL, EXIT_LOCKED, EXIT_OK, Lease, LockLost,  # noqa: E402
                               LockNotAcquired, default_holder, write_report)
from portwatch.store import SupabaseStore, create_supabase_client  # noqa: E402

JOB = "portwatch_collect"
log = logging.getLogger("collect_portwatch")


def _github_output(**values) -> None:
    path = os.getenv("GITHUB_OUTPUT")
    if path:
        with open(path, "a", encoding="utf-8") as fh:
            for k, v in values.items():
                fh.write(f"{k}={v}\n")


def main(*, store=None, client=None, today=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    try:
        settings = Settings.from_env()
    except ConfigError as exc:
        log.error("configuration error: %s", exc)
        return EXIT_FATAL
    today = today or datetime.now(timezone.utc).date()
    run_key = default_holder()
    try:
        store = store or SupabaseStore(create_supabase_client())
    except Exception:
        log.exception("cannot create database client")
        return EXIT_FATAL

    lease = Lease(store, settings.lock_ttl_seconds, holder=run_key)
    try:
        lease.acquire()
    except LockNotAcquired as exc:
        log.error("%s — another pipeline run is writing; exiting without changes", exc)
        write_report(JOB, {"headline": {"status": "locked"}})
        _github_output(collection_status="locked", collection_failures=0)
        return EXIT_LOCKED
    except Exception:
        log.exception("could not acquire pipeline lock (is schema_v8 applied?)")
        return EXIT_FATAL

    run_id = None
    try:
        run_id = store.start_run(JOB, run_key)
    except Exception:
        log.exception("could not record run start (continuing)")

    own_client = client is None
    client = client or PortWatchClient(settings)
    status, code, report = "failed", EXIT_FATAL, {"headline": {"status": "failed"}}
    try:
        report = run_collection(store, client, settings=settings, today=today, lease=lease,
                                manual_map=os.getenv("PORTWATCH_PORT_MAP"),
                                mpci_watch=mpci_watchlist(os.getenv("PORTWATCH_WATCHLIST") or os.getenv("ECONDB_WATCHLIST")),
                                run_key=run_key)
        failures = report["headline"]["collection_failures"]
        status = "partial" if failures else "ok"
        report["headline"]["status"] = status
        code = EXIT_OK
        _github_output(collection_status=status, collection_failures=failures)
    except LockLost as exc:
        log.error("%s", exc)
        status, code = "lock_lost", EXIT_LOCKED
        report = {"headline": {"status": status}, "request_stats": client.stats.as_dict()}
    except Exception as exc:
        log.exception("collection aborted")
        report = {"headline": {"status": "failed", "error": f"{type(exc).__name__}: {exc}"},
                  "request_stats": client.stats.as_dict()}
        _github_output(collection_status="failed", collection_failures=-1)
    finally:
        try:
            store.finish_run(run_id, status, report)
        except Exception:
            log.exception("could not record run result")
        write_report(JOB, report)
        lease.release()
        if own_client:
            client.close()
    h = report.get("headline", {})
    log.info("PortWatch collection %s: %s", status, h)
    for f in report.get("failed_ports", []):
        print(f"::warning title=PortWatch {f['port']}::{f['status']} ({f['kind']}): {f['error']}")
    return code


if __name__ == "__main__":
    sys.exit(main())
