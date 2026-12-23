"""
scripts/pipeline_health.py — 수집·지수 단계 결과를 모아 워크플로 성공/실패를 결정 (마지막 단계, always)

실패(exit 1)
  * 수집 리포트가 없거나 치명 오류 / 잠금 상실
  * 항만 수집 실패(failed / partial / mapping_conflict / no_data)가 1건 이상
  * MPCI·MJPI 단계 리포트가 없거나 실패
경고만
  * 매핑 미해결 항만(설정 문제) / MJPI 공개 게이트 보류(마지막 공식값 유지)
  * PortWatch 쪽 요청 제한(429·서킷 오픈·미시도)으로 인한 항만 수집 실패 —
    단, 그 항만의 마지막 데이터가 허용 신선도(PORTWATCH_MPCI_MAX_STALENESS_DAYS, 기본 21일) 안일 때만.
    PortWatch(ArcGIS) 429 는 IMF 쪽 전체 쿼리 한도라 우리가 고칠 수 없고, 다음 실행에서 자동 회복된다.
    신선도를 넘기면 다시 실패로 본다.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import date

# PortWatch 쪽 한도 때문에 생긴 실패 — 데이터가 아직 신선하면 경고로만 남긴다.
SOURCE_THROTTLE_KINDS = frozenset({"rate_limited", "circuit_open", "not_attempted", "budget_exhausted"})
DEFAULT_MAX_STALENESS_DAYS = 21


def _max_staleness_days() -> int:
    raw = (os.getenv("PORTWATCH_MPCI_MAX_STALENESS_DAYS") or "").strip()
    try:
        return int(raw) if raw else DEFAULT_MAX_STALENESS_DAYS
    except ValueError:
        return DEFAULT_MAX_STALENESS_DAYS


def _throttled_but_fresh(f: dict, as_of: date, max_days: int) -> int | None:
    """Days of age when the failure is a source throttle on still-fresh data, else None."""
    if f.get("kind") not in SOURCE_THROTTLE_KINDS or not f.get("data_through"):
        return None
    try:
        age = (as_of - date.fromisoformat(f["data_through"][:10])).days
    except ValueError:
        return None
    return age if age <= max_days else None


def load(dirname: str, job: str) -> dict | None:
    path = os.path.join(dirname, f"{job}.json")
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def evaluate(dirname: str) -> tuple[int, list[str], list[str]]:
    errors, warnings = [], []
    collect = load(dirname, "portwatch_collect")
    mpci = load(dirname, "mpci_portwatch_index")
    mjpi = load(dirname, "mjpi")
    if not collect:
        errors.append("collection report missing (step crashed before reporting)")
    else:
        h = collect.get("headline", {})
        if h.get("status") not in ("ok", "partial"):
            errors.append(f"collection status {h.get('status')}: {h.get('error', '')}")
        try:
            as_of = date.fromisoformat(h.get("as_of") or "")
        except ValueError:
            as_of = date.today()
        max_days = _max_staleness_days()
        for f in collect.get("failed_ports", []):
            age = _throttled_but_fresh(f, as_of, max_days)
            if age is not None:
                warnings.append(f"collection {f['port']} {f['status']} [{f.get('kind')}]: PortWatch throttled; "
                                f"kept data through {f['data_through']} ({age}d old, limit {max_days}d)")
            else:
                errors.append(f"collection {f['port']} {f['status']} [{f.get('kind')}]: {f.get('error')}")
        for c in collect.get("configuration_issues", []):
            warnings.append(f"mapping {c['port']} {c['status']}: {c.get('reason')}")
    if not mpci or mpci.get("headline", {}).get("status") not in ("ok",):
        errors.append(f"MPCI PortWatch index status {(mpci or {}).get('headline', {}).get('status', 'missing')}")
    if not mjpi:
        errors.append("MJPI report missing")
    else:
        h = mjpi.get("headline", {})
        if h.get("status") == "held":
            warnings.append(f"MJPI {h.get('scope')} publication held ({','.join(h.get('reasons') or [])}); "
                            f"last known good kept: {h.get('published')}")
        elif h.get("status") != "ok":
            errors.append(f"MJPI status {h.get('status')}")
    return (1 if errors else 0), errors, warnings


def main() -> int:
    dirname = os.getenv("MPCI_REPORT_DIR", "reports")
    code, errors, warnings = evaluate(dirname)
    for w in warnings:
        print(f"::warning title=PortWatch pipeline::{w}")
    for e in errors:
        print(f"::error title=PortWatch pipeline::{e}")
    print("pipeline health:", "FAIL" if code else "OK", f"({len(errors)} errors, {len(warnings)} warnings)")
    return code


if __name__ == "__main__":
    sys.exit(main())
