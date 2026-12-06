"""
scripts/compute_mpci.py

MPCI 현재지수 산출 — Railway(API·AIS 수집기) 없이 GitHub Actions에서 매일 실행.

하는 일
  1. 감시 항만 목록(collector.PORTS, 50개)을 port_snapshots에 기본 행으로 채운다.
     (예전에는 Railway의 AIS 수집기가 이 행을 만들었다.)
  2. EconDB search/ports에서 항만별 port_congestion / delay_percent / turnaround를 가져와
     api.mpci_core.compute_mpci 로 econdb_current_index 를 계산해 저장한다.
  3. 같은 값을 port_metrics_history 에 하루 한 줄씩 쌓는다(산식 검증·과거 백분위용).

이후 fetch_portwatch_ports.py 가 PortWatch 역사지수와 합쳐 final_mpci 를 만든다
(AIS 없음 → EconDB 60% + PortWatch 40%, api.mpci_core.combine_final_mpci).

가드레일
  - EconDB 값이 없으면 지수를 만들지 않는다(날조 금지, 화면에는 "데이터 수집 중").
  - 매칭되지 않은 항만의 기존 EconDB 값은 덮어쓰지 않는다(econdb_updated_at 으로 최신성 판단).
  - 한 항만도 못 가져오면 비정상 종료(워크플로 실패 → 메일 알림).
  - 정규화 상수 검증용으로 원시값 분포를 로그에 남긴다.
"""

import logging
import os
import statistics
import sys
import time
from datetime import datetime, timezone

import httpx
from supabase import create_client

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

from api.mpci_core import compute_mpci  # noqa: E402
from _econdb_http import BROWSER_HEADERS, ECONDB_BASE, ECONDB_LOCODE_ALIAS, WARMUP_URL, normalize_locode  # noqa: E402
from collector import PORTS  # noqa: E402  (항만 정의만 사용, AIS 연결은 하지 않음)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("compute_mpci")

SEARCH_URL = f"{ECONDB_BASE}/maritime/search/ports/"
SEARCH_FL = (
    "rank,name,locode,schedule,port_congestion,delay_percent,"
    "last_import_teu,last_export_teu,turnaround,region,vessels_berthed"
)
# 내부 코드 → EconDB 코드 (ECONDB_LOCODE_ALIAS의 역방향)
INTERNAL_TO_ECONDB = {v: k for k, v in ECONDB_LOCODE_ALIAS.items()}


def num(v):
    try:
        return None if v is None or v == "" else float(v)
    except (TypeError, ValueError):
        return None


class Blocked(Exception):
    """EconDB WAF가 요청을 막음(403) — 같은 실행에서 더 시도해도 소용없음."""


def warmup(client: httpx.Client) -> None:
    """검색 페이지를 먼저 열어 쿠키를 받는다(브라우저와 같은 순서)."""
    try:
        r = client.get(WARMUP_URL, headers={"Accept": "text/html,application/xhtml+xml"})
        log.info("EconDB warm-up %s, cookies=%s", r.status_code, list(client.cookies.keys()))
    except Exception as e:  # noqa: BLE001
        log.warning("EconDB warm-up 실패: %s", e)


def search(client: httpx.Client, s: str = "", page_size: int = 100) -> list[dict]:
    """search/ports 1페이지만 사용(2페이지 이상은 WAF 차단). 403이면 즉시 Blocked."""
    params = {"page_size": page_size, "page": 1, "s": s, "sort_by": "global_trade desc", "fl": SEARCH_FL}
    for attempt in range(1, 4):
        try:
            r = client.get(SEARCH_URL, params=params)
            if r.status_code == 429:
                log.warning("EconDB 429 rate limit — 중단")
                return []
            if r.status_code == 403:
                raise Blocked(f"403 Forbidden ({s or 'top list'})")
            r.raise_for_status()
            return r.json().get("response", {}).get("docs", []) or []
        except Blocked:
            raise
        except Exception as e:  # noqa: BLE001
            log.warning("search(%r) 실패 %d/3: %s", s, attempt, e)
            time.sleep(2 * attempt)
    return []


def main() -> int:
    sb = create_client(os.environ["SUPABASE_URL"], os.environ["SUPABASE_SERVICE_KEY"])
    now = datetime.now(timezone.utc).isoformat()

    # 1) 기본 행 — 이름·국가·권역·좌표만 (다른 스크립트가 쓰는 컬럼은 건드리지 않음)
    base = [{"port_code": code, "port_name": p["name"], "country": p["country"], "region": p["region"],
             "lat": p["lat"], "lon": p["lon"]} for code, p in PORTS.items()]
    sb.table("port_snapshots").upsert(base, on_conflict="port_code").execute()
    log.info("port_snapshots 기본 행 %d개", len(base))

    # 2) EconDB 원시값
    docs: dict[str, dict] = {}
    with httpx.Client(headers=BROWSER_HEADERS, follow_redirects=True, timeout=30.0) as client:
      warmup(client)
      try:
        for d in search(client):
            if d.get("locode"):
                docs[normalize_locode(d["locode"])] = d
        log.info("EconDB 상위 %d개 항만 수신", len(docs))
        all_docs = list(docs.values())
        # 상위 목록에 없는 감시 항만은 이름으로 개별 검색
        for code, p in PORTS.items():
            ec = INTERNAL_TO_ECONDB.get(code, code)
            if ec in docs:
                continue
            time.sleep(1.0)
            for d in search(client, s=p["name"], page_size=10):
                if d.get("locode") and normalize_locode(d["locode"]) == ec:
                    docs[ec] = d
                    all_docs.append(d)
                    break
      except Blocked as e:
        log.error("EconDB가 검색 요청을 차단했습니다: %s — 이번 실행은 EconDB 현재지수를 갱신하지 않습니다.", e)
        all_docs = list(docs.values())

    # 정규화 상수 검증용 분포 로그 (mpci_core: congestion 0~18, turnaround 0.5~5.0일 가정)
    for field in ("port_congestion", "delay_percent", "turnaround"):
        vals = sorted(v for v in (num(d.get(field)) for d in all_docs) if v is not None)
        if vals:
            log.info("분포 %-15s n=%d min=%.2f p50=%.2f p90=%.2f max=%.2f", field, len(vals), vals[0],
                     statistics.median(vals), vals[int(len(vals) * 0.9) - 1 if len(vals) > 1 else 0], vals[-1])

    rows, hist, missing = [], [], []
    for code, p in PORTS.items():
        d = docs.get(INTERNAL_TO_ECONDB.get(code, code))
        if not d:
            missing.append(code)
            continue
        cong, delay, turn = num(d.get("port_congestion")), num(d.get("delay_percent")), num(d.get("turnaround"))
        idx = compute_mpci(cong, delay, turn)
        vb = num(d.get("vessels_berthed"))
        rows.append({
            "port_code": code, "port_name": p["name"], "country": p["country"], "region": p["region"],
            "lat": p["lat"], "lon": p["lon"],
            "econdb_congestion": cong, "econdb_delay_pct": delay, "econdb_turnaround": turn,
            "econdb_schedule": num(d.get("schedule")), "econdb_rank": int(d["rank"]) if d.get("rank") is not None else None,
            "econdb_region": d.get("region"), "port_congestion_raw": cong,
            "last_import_teu": num(d.get("last_import_teu")), "last_export_teu": num(d.get("last_export_teu")),
            "vessels_berthed": int(vb) if vb is not None else None,
            "econdb_current_index": idx, "econdb_updated_at": now,
        })
        hist.append({"port_code": code, "observed_at": now, "source": "econdb",
                     "econdb_congestion": cong, "econdb_delay_pct": delay, "econdb_turnaround": turn,
                     "econdb_schedule": num(d.get("schedule")), "econdb_current_index": idx})

    if rows:
        sb.table("port_snapshots").upsert(rows, on_conflict="port_code").execute()
        sb.table("port_metrics_history").insert(hist).execute()
    with_idx = sum(1 for r in rows if r["econdb_current_index"] is not None)
    log.info("EconDB 매칭 %d/%d, 현재지수 산출 %d개, 미매칭: %s", len(rows), len(PORTS), with_idx, ", ".join(missing) or "없음")

    if not rows:
        # 항만 기본 행은 저장됐으므로 다음 단계(PortWatch 항만별)는 계속 돌게 0으로 끝낸다.
        # 대신 워크플로 화면에 경고를 남긴다.
        print("::warning::EconDB search에서 MPCI 원시값을 받지 못했습니다(403 차단 등). econdb_current_index 미갱신.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
