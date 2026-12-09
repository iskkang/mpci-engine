"""
scripts/mjpi.py — MJPI (MTL Japan Port Activity Index) 산출 · 공개 게이트 · 검증 (DB 전용)

정의는 portwatch/mjpi_calc.py 참고. 대표 지수 JP5 = 東京·横浜·名古屋·大阪·神戸.

v2 변경
  * PortWatch 를 직접 호출하지 않는다 — scripts/collect_portwatch.py 가 MPCI 와 함께 한 번만 수집
  * 결측 물량을 0 으로 바꾸지 않는다. 28일 창은 모든 항만의 28일이 다 있어야 계산
  * 공식 공개(mjpi_publication)는 3개 기준연도 + 최신성 게이트 통과 시에만 갱신,
    미통과 시 마지막 공식값을 유지하고 사유만 기록
  * 같은 입력이면 같은 결과 — 입력 해시(input_hash)와 산식 버전(calc_version) 기록
  * 일본 외 항만의 수집 실패와 무관하게 계산 (필요한 일본 항만 데이터만 본다)

검증: 국토교통성 월간 TEU(port_throughput)와 비교해 mjpi_validation 에 날짜별 1행 (재실행해도 중복 없음).
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from portwatch import mjpi_calc as calc  # noqa: E402
from portwatch.config import ConfigError, Settings  # noqa: E402
from portwatch.mapping import VERIFIED_METHODS  # noqa: E402
from portwatch.runtime import (EXIT_FATAL, EXIT_LOCKED, EXIT_OK, Lease, LockLost,  # noqa: E402
                               LockNotAcquired, default_holder, now_iso, write_report)
from portwatch.store import SupabaseStore, create_supabase_client  # noqa: E402

JOB = "mjpi"
log = logging.getLogger("mjpi")
PUBLICATION_VALUE_FIELDS = ("obs_date", "mjpi", "yoy_pct", "baseline_28d", "cont_volume_28d",
                            "cont_calls_28d", "baseline_years")


def load_inputs(store):
    port_map = store.load_port_map()
    verified = {c: str(m["portwatch_portid"]) for c, m in port_map.items()
                if c in calc.ALL_CODES and m.get("is_active") and m.get("match_method") in VERIFIED_METHODS}
    raw = store.load_daily(list(verified), calc.HISTORY_START,
                           "recorded_date,portwatch_portid,import_container,export_container,portcalls_container")
    daily = {}
    for code in calc.ALL_CODES:
        rows = [r for r in raw.get(code, []) if str(r.get("portwatch_portid")) == verified.get(code)]
        daily[code] = calc.port_series(rows)
    return daily, verified


def run(store, lease, settings: Settings, today) -> dict:
    daily, verified = load_inputs(store)
    try:
        throughput = store.load_throughput(calc.ALL_CODES)
        throughput_error = None
    except Exception as exc:  # validation is advisory; never blocks the index
        throughput, throughput_error = [], f"{type(exc).__name__}: {exc}"[:200]
    stamp = now_iso()
    scopes_report = {}
    for scope, codes in calc.scopes().items():
        try:
            scopes_report[scope] = _run_scope(store, lease, settings, today, scope, codes, daily, verified,
                                              throughput, throughput_error, stamp)
        except LockLost:
            raise
        except Exception as exc:
            log.exception("MJPI scope %s failed", scope)
            scopes_report[scope] = {"codes": codes, "gate": "error", "reasons": [f"{type(exc).__name__}: {exc}"[:300]]}

    head = scopes_report.get(calc.HEADLINE_SCOPE, {})
    return {"headline": {"scope": calc.HEADLINE_SCOPE, "gate": head.get("gate"), "reasons": head.get("reasons"),
                         "latest": head.get("latest"), "published": head.get("published"),
                         "input_hash": head.get("input_hash"), "calc_version": calc.CALC_VERSION},
            "scopes": scopes_report}


def _run_scope(store, lease, settings, today, scope, codes, daily, verified, throughput, throughput_error, stamp):
    series = calc.combine(daily, codes)
    rows = calc.compute_index(series)
    digest = calc.input_hash(series)
    published = store.load_publication(scope)
    gate = calc.evaluate_gate(rows, today=today, published=published,
                              max_staleness_days=settings.mjpi_max_staleness_days)
    entry = {"codes": codes, "unmapped": [c for c in codes if c not in verified],
             "complete_days": len(series), "rows": len(rows), "input_hash": digest,
             "gate": "publish" if gate.publish else "hold", "reasons": gate.reasons}
    if rows:
        out = [{**r, "scope": scope, "calc_version": calc.CALC_VERSION, "updated_at": stamp}
               for r in rows if r["obs_date"] >= calc.OUTPUT_START.isoformat()]
        lease.renew()
        store.upsert_mjpi_daily(out)
        store.delete_mjpi_other_versions(scope, calc.CALC_VERSION)
        last = rows[-1]
        entry["latest"] = {k: last[k] for k in ("obs_date", "mjpi", "yoy_pct", "baseline_years", "is_official")}

    pub = {"scope": scope, "gate_status": "publish" if gate.publish else "hold",
           "gate_reasons": gate.reasons, "gate_checked_at": stamp,
           "candidate_obs_date": gate.candidate["obs_date"] if gate.candidate else None,
           "candidate_mjpi": gate.candidate["mjpi"] if gate.candidate else None}
    if gate.publish:
        cand = gate.candidate
        changed = (not published or str(published.get("obs_date"))[:10] != cand["obs_date"]
                   or published.get("input_hash") != digest or published.get("mjpi") != cand["mjpi"])
        pub.update({k: cand[k] for k in PUBLICATION_VALUE_FIELDS})
        pub.update({"calc_version": calc.CALC_VERSION, "input_hash": digest})
        if changed:
            pub["published_at"] = stamp
    lease.renew()
    store.upsert_publication(pub)
    after = store.load_publication(scope) or {}
    entry["published"] = {"obs_date": after.get("obs_date"), "mjpi": after.get("mjpi"),
                          "kept_last_known_good": not gate.publish and after.get("mjpi") is not None}

    if series:
        v = calc.validate_against_mlit(series, throughput, codes, scope)
        v.update({"validation_date": today.isoformat(), "calc_version": calc.CALC_VERSION,
                  "input_hash": digest, "run_at": stamp})
        if throughput_error:
            v.setdefault("details", {})["throughput_error"] = throughput_error
        store.upsert_validation(v)
        entry["validation"] = {k: v.get(k) for k in ("n_months", "r_level", "r_yoy", "direction_hit", "mape_nowcast")}
    log.info("MJPI %-6s latest=%s gate=%s %s published=%s", scope, entry.get("latest"), entry["gate"],
             ",".join(gate.reasons), entry["published"])
    return entry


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
        report = run(store, lease, settings, today)
        status = "ok" if report["headline"]["gate"] == "publish" else "held"
        report["headline"]["status"] = status
        code = EXIT_OK
    except LockLost as exc:
        log.error("%s", exc)
        status, code = "lock_lost", EXIT_LOCKED
    except Exception:
        log.exception("MJPI aborted")
    finally:
        try:
            store.finish_run(run_id, status, report)
        except Exception:
            log.exception("could not record run result")
        write_report(JOB, report)
        lease.release()
    return code


if __name__ == "__main__":
    sys.exit(main())
