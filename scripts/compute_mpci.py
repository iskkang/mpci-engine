"""
scripts/compute_mpci.py

MPCI 현재지수 산출 — Railway(API·AIS 수집기) 없이 GitHub Actions에서 매일 실행.

하는 일
  1. 감시 항만 목록(collector.PORTS, 53개)을 port_snapshots에 기본 행으로 채운다.
     (예전에는 Railway의 AIS 수집기가 이 행을 만들었다.)
  2. econdb-collector.yml이 매시간 쌓는 EconDB 위젯 데이터(econdb_widget_timeseries)로
     v2 현재지수를 계산한다 — api.mpci_core.compute_mpci_widget (야드 50·선석 30·결항 20).
     EconDB search/ports가 GitHub Actions IP를 403으로 막아 v1 산식(혼잡·지연·회항)은 쓸 수 없다.
  3. 같은 값을 port_metrics_history에 하루 한 줄씩 쌓는다(검증·과거 백분위용).

이후 fetch_portwatch_ports.py가 PortWatch 역사지수와 합쳐 final_mpci를 만든다
(AIS 없음 → EconDB 60% + PortWatch 40%, api.mpci_core.combine_final_mpci).

가드레일
  - 위젯 데이터가 없는 항만은 지수를 만들지 않는다(날조 금지, 화면에는 "데이터 수집 중").
  - 야드는 "완료된 주"만 사용(이번 주 부분 집계는 제외).
  - 외부 호출 없음(DB만 읽음) → WAF 차단 영향 없음.
"""

import logging
import os
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from supabase import create_client

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

from api.mpci_core import berth_score, blank_score, compute_mpci_widget, yard_score  # noqa: E402
from _econdb_http import ECONDB_LOCODE_ALIAS, normalize_locode  # noqa: E402
from collector import PORTS  # noqa: E402  (항만 정의만 사용, AIS 연결은 하지 않음)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("compute_mpci")


def fetch_all(sb, table, select, build, page=1000):
    rows, off = [], 0
    while True:
        part = build(sb.table(table).select(select)).range(off, off + page - 1).execute().data
        rows += part
        if len(part) < page:
            return rows
        off += page


def num(v):
    try:
        return None if v is None else float(v)
    except (TypeError, ValueError):
        return None


def r1(x):
    return None if x is None else round(x, 1)


def main() -> int:
    sb = create_client(os.environ["SUPABASE_URL"], os.environ["SUPABASE_SERVICE_KEY"])
    now = datetime.now(timezone.utc)

    # 1) 기본 행
    base = [{"port_code": c, "port_name": p["name"], "country": p["country"], "region": p["region"],
             "lat": p["lat"], "lon": p["lon"]} for c, p in PORTS.items()]
    sb.table("port_snapshots").upsert(base, on_conflict="port_code").execute()
    log.info("port_snapshots 기본 행 %d개", len(base))

    # 2) 감시 항만 ↔ EconDB locode('SG SIN' 형식)
    econ = fetch_all(sb, "econdb_ports", "locode", lambda q: q)
    watch = {}
    for r in econ:
        code = normalize_locode(r["locode"])
        code = ECONDB_LOCODE_ALIAS.get(code, code)
        if code in PORTS:
            watch[r["locode"]] = code
    log.info("EconDB에 있는 감시 항만 %d/%d", len(watch), len(PORTS))
    if not watch:
        print("::warning::econdb_ports에 감시 항만이 없습니다. econdb-collector sync-ports를 먼저 실행하세요.")
        return 0

    since = (now - timedelta(days=130)).isoformat()
    ts = fetch_all(sb, "econdb_widget_timeseries", "locode,endpoint_type,series_code,observed_at,value",
                   lambda q: q.in_("locode", list(watch)).gte("observed_at", since).lte("observed_at", now.isoformat()))
    log.info("위젯 시계열 %d행", len(ts))

    yard = defaultdict(lambda: defaultdict(dict))   # locode -> date -> series -> value
    berth = defaultdict(lambda: [0.0, 0.0, 0])      # locode -> [teu7, ly7, points]
    blank = defaultdict(lambda: [0.0, 0.0])          # locode -> [blanked, actual]
    week_cut = (now - timedelta(days=7)).date().isoformat()      # 완료된 주만
    d7, d28 = (now - timedelta(days=7)).isoformat(), (now - timedelta(days=28)).isoformat()
    for r in ts:
        v = num(r["value"])
        if v is None:
            continue
        lc, ep, sc, at = r["locode"], r["endpoint_type"], r["series_code"], r["observed_at"]
        if ep == "containers_in_terminal" and at[:10] <= week_cut:
            yard[lc][at[:10]][sc] = v
        elif ep == "weekly_schedule_profile" and at >= d7:
            if sc == "TEU":
                berth[lc][0] += v
                berth[lc][2] += 1
            elif sc == "TEU_Last_Year":
                berth[lc][1] += v
        elif ep == "omissions_time_series" and at >= d28:
            if sc.startswith("Blanked"):
                blank[lc][0] += v
            elif sc == "Actual capacity":
                blank[lc][1] += v

    rows, hist, nodata = [], [], []
    stamp = now.isoformat()
    for lc, code in sorted(watch.items(), key=lambda x: x[1]):
        y_score = y_week = None
        weeks = [d for d, s in yard[lc].items() if all(k in s for k in ("imports", "exports", "transshipments", "min", "max"))]
        if weeks:
            y_week = max(weeks)
            s = yard[lc][y_week]
            y_score = yard_score(s["imports"] + s["exports"] + s["transshipments"], s["min"], s["max"])
        teu7, ly7, pts = berth[lc]
        b_score = berth_score(teu7, ly7) if pts else None
        bl, act = blank[lc]
        o_score = blank_score(bl / (bl + act) * 100.0) if (bl + act) > 0 else None
        idx, parts = compute_mpci_widget(y_score, b_score, o_score)
        if idx is None:
            nodata.append(code)
            continue
        rows.append({"port_code": code, "econdb_current_index": idx, "econdb_index_parts": parts,
                     "econdb_yard_score": r1(y_score), "econdb_berth_score": r1(b_score), "econdb_blank_score": r1(o_score),
                     "econdb_data_week": y_week, "econdb_updated_at": stamp,
                     # v1 입력은 더 이상 받지 못하므로 비워 둔다(오래된 값이 최신처럼 보이지 않게)
                     "econdb_congestion": None, "econdb_delay_pct": None, "econdb_turnaround": None})
        hist.append({"port_code": code, "observed_at": stamp, "source": "econdb_widget", "econdb_current_index": idx,
                     "econdb_index_parts": parts, "econdb_yard_score": r1(y_score),
                     "econdb_berth_score": r1(b_score), "econdb_blank_score": r1(o_score)})

    for r in rows:  # 기본 행이 있으므로 해당 컬럼만 갱신
        sb.table("port_snapshots").update({k: v for k, v in r.items() if k != "port_code"}).eq("port_code", r["port_code"]).execute()
    if hist:
        sb.table("port_metrics_history").insert(hist).execute()

    vals = sorted(r["econdb_current_index"] for r in rows)
    if vals:
        log.info("현재지수 %d개 산출 (min %.1f / 중앙 %.1f / max %.1f)", len(vals), vals[0], vals[len(vals) // 2], vals[-1])
    for r in rows:
        log.info("  %s %5.1f  [%s] yard=%s berth=%s blank=%s week=%s", r["port_code"], r["econdb_current_index"],
                 r["econdb_index_parts"], r["econdb_yard_score"], r["econdb_berth_score"], r["econdb_blank_score"], r["econdb_data_week"])
    log.info("위젯 데이터 아직 없음(수집 대기): %s", ", ".join(nodata) or "없음")
    return 0


if __name__ == "__main__":
    sys.exit(main())
