"""
scripts/mjpi.py — MJPI (MTL Japan Port Activity Index) 산출 + 검증

정의
  대상   : 대표 지수 JP5 = 東京·横浜·名古屋·大阪·神戸 합계 (川崎는 PortWatch 추정 노이즈가 커서 제외,
           MLIT 기준 6항 물량의 1% 미만). JP6·항만별은 비교·검증용.
  원자료 : IMF PortWatch 일별 추정치 — 컨테이너 수출입 물량(import_container+export_container, 톤)
           과 컨테이너선 입항 수(portcalls_container)
  산식   : 최근 28일 컨테이너 물량 합계 ÷ 직전 3개 연도 같은 28일 창의 평균 × 100
           → 100 = 그 시기 평년 수준, 110 = 평년보다 10% 많음 (계절 보정)
  보조   : 전년 같은 28일 대비 증감률(yoy_pct)

검증 (공개 전 필수)
  국토교통성 항만조사의 월간 컨테이너 취급량(TEU)과 비교한다.
  - r_level : 월간 PortWatch 물량 vs MLIT TEU 상관
  - r_yoy   : 월간 전년동월비끼리의 상관
  - direction_hit : 전년동월비 방향(증·감) 일치율
  - mape_nowcast : 직전 12개월 비율로 MLIT TEU를 미리 추정했을 때 평균 오차(%)
  결과는 mjpi_validation 에 저장. 공개 여부는 이 수치를 보고 사람이 판단한다.

주의: PortWatch 물량은 AIS 흘수 기반 추정치(톤)이며 TEU가 아니다. 지수는 수준이 아니라
      '평년 대비 활동량'만 말한다. 혼잡도와는 다른 지표다.
"""

import logging
import math
import os
import sys
import time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

import httpx
from supabase import create_client

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))
from fetch_portwatch_ports import CATALOG_URL, fetch_daily_for_port, upsert_chunks  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("mjpi")

MAJOR6 = ["JPTYO", "JPYOK", "JPKWS", "JPNGO", "JPOSA", "JPUKB"]
EXTRA = ["JPHKT"]
HISTORY_START = date(2019, 1, 1)
WINDOW = 28
BASE_YEARS = 3


def fetch_portids(codes: list[str]) -> dict[str, dict]:
    """PortWatch 카탈로그에서 LOCODE로 portid 찾기 (일본만 조회)."""
    params = {"where": "ISO3='JPN'", "outFields": "portid,portname,LOCODE", "f": "json", "resultRecordCount": 2000}
    r = httpx.get(CATALOG_URL, params=params, timeout=60)
    r.raise_for_status()
    found = {}
    for f in r.json().get("features", []):
        a = f.get("attributes") or {}
        for lc in str(a.get("LOCODE") or "").replace(";", ",").split(","):
            lc = lc.strip().replace(" ", "").upper()
            if lc in codes and lc not in found:
                found[lc] = {"portid": a["portid"], "name": a.get("portname")}
    return found


def sync_daily(sb, codes: list[str]) -> None:
    ids = fetch_portids(codes)
    for code in codes:
        if code not in ids:
            log.warning("PortWatch 카탈로그에서 %s 를 찾지 못함", code)
            continue
        # 이미 저장된 마지막 날짜 이후만 받는다 (첫 실행은 2019년부터)
        last = sb.table("portwatch_port_daily").select("recorded_date").eq("port_code", code) \
            .order("recorded_date", desc=True).limit(1).execute().data
        first = sb.table("portwatch_port_daily").select("recorded_date").eq("port_code", code) \
            .order("recorded_date").limit(1).execute().data
        if first and first[0]["recorded_date"] <= HISTORY_START.isoformat() and last:
            start = date.fromisoformat(last[0]["recorded_date"][:10]) - timedelta(days=14)
        else:
            start = HISTORY_START
        with httpx.Client(timeout=60) as client:
            rows = fetch_daily_for_port(client, code, ids[code]["portid"], start)
        for r in rows:  # ArcGIS date는 epoch ms
            d = r["recorded_date"]
            if isinstance(d, (int, float)):
                r["recorded_date"] = datetime.fromtimestamp(d / 1000, tz=timezone.utc).date().isoformat()
        upsert_chunks(sb, "portwatch_port_daily", rows, "port_code,recorded_date")
        log.info("%s (%s, %s): %d일치 저장 (%s~)", code, ids[code]["portid"], ids[code]["name"], len(rows), start)
        time.sleep(0.5)


def load_daily(sb, codes):
    out = defaultdict(dict)  # code -> date -> (volume, calls)
    for code in codes:
        off = 0
        while True:
            part = sb.table("portwatch_port_daily").select("recorded_date,import_container,export_container,portcalls_container") \
                .eq("port_code", code).gte("recorded_date", HISTORY_START.isoformat()).order("recorded_date") \
                .range(off, off + 999).execute().data
            for r in part:
                vol = (r["import_container"] or 0) + (r["export_container"] or 0)
                out[code][date.fromisoformat(r["recorded_date"][:10])] = (float(vol), float(r["portcalls_container"] or 0))
            if len(part) < 1000:
                break
            off += 1000
    return out


def combine(daily, codes):
    days = sorted(set.intersection(*[set(daily[c]) for c in codes])) if all(daily[c] for c in codes) else []
    return {d: (sum(daily[c][d][0] for c in codes), sum(daily[c][d][1] for c in codes)) for d in days}


def compute_index(series: dict) -> list[dict]:
    days = sorted(series)
    if not days:
        return []
    have = set(days)
    roll = {}
    for d in days:
        win = [d - timedelta(days=i) for i in range(WINDOW)]
        if all(w in have for w in win):
            roll[d] = (sum(series[w][0] for w in win), sum(series[w][1] for w in win))
    out = []
    for d, (vol, calls) in roll.items():
        base = []
        for k in range(1, BASE_YEARS + 1):
            try:
                past = d.replace(year=d.year - k)
            except ValueError:  # 2월 29일
                past = d.replace(year=d.year - k, day=28)
            if past in roll:
                base.append(roll[past][0])
        prev = roll.get(d.replace(year=d.year - 1) if not (d.month == 2 and d.day == 29) else d.replace(year=d.year - 1, day=28))
        out.append({
            "obs_date": d.isoformat(), "cont_volume_28d": round(vol, 1), "cont_calls_28d": calls,
            "baseline_28d": round(sum(base) / len(base), 1) if base else None,
            "mjpi": round(vol / (sum(base) / len(base)) * 100, 1) if base and sum(base) > 0 else None,
            "yoy_pct": round((vol / prev[0] - 1) * 100, 1) if prev and prev[0] > 0 else None,
            "baseline_years": len(base),
        })
    return out


def corr(a, b):
    n = len(a)
    if n < 6:
        return None
    ma, mb = sum(a) / n, sum(b) / n
    va = math.sqrt(sum((x - ma) ** 2 for x in a))
    vb = math.sqrt(sum((y - mb) ** 2 for y in b))
    return round(sum((x - ma) * (y - mb) for x, y in zip(a, b)) / (va * vb), 3) if va and vb else None


def validate(sb, daily, scope, codes) -> dict:
    # PortWatch 월합계
    pw = defaultdict(float)
    days_in = defaultdict(int)
    comb = combine(daily, codes)
    for d, (vol, _) in comb.items():
        pw[(d.year, d.month)] += vol
        days_in[(d.year, d.month)] += 1
    # MLIT 월간 TEU (항만별 합계)
    ml = defaultdict(float)
    cnt = defaultdict(int)
    rows = sb.table("port_throughput").select("port_code,year,month,teu").in_("port_code", codes).execute().data
    for r in rows:
        if r["teu"] is not None:
            ml[(r["year"], r["month"])] += float(r["teu"])
            cnt[(r["year"], r["month"])] += 1
    months = sorted(m for m in ml if cnt[m] == len(codes) and m in pw
                    and days_in[m] >= 28)  # 해당 월의 모든 항만 MLIT값 + PortWatch 거의 전일
    if len(months) < 12:
        return {"scope": scope, "n_months": len(months), "details": {"note": "검증 기간 부족"}}
    lv_pw = [pw[m] for m in months]
    lv_ml = [ml[m] for m in months]
    yoy = [((pw[m] / pw[(m[0] - 1, m[1])] - 1) * 100, (ml[m] / ml[(m[0] - 1, m[1])] - 1) * 100)
           for m in months if (m[0] - 1, m[1]) in pw and (m[0] - 1, m[1]) in ml and (m[0] - 1, m[1]) in months]
    hits = [1 if (a > 0) == (b > 0) else 0 for a, b in yoy]
    # nowcast: 직전 12개월 TEU/물량 비율의 중앙값 × 이번 달 물량
    errs, sample = [], []
    for i, m in enumerate(months):
        prior = months[max(0, i - 12):i]
        if len(prior) < 6:
            continue
        ratios = sorted(ml[p] / pw[p] for p in prior if pw[p] > 0)
        k = ratios[len(ratios) // 2]
        est = pw[m] * k
        errs.append(abs(est - ml[m]) / ml[m] * 100)
        sample.append({"month": f"{m[0]}-{m[1]:02d}", "mlit_teu": round(ml[m]), "nowcast_teu": round(est)})
    res = {
        "scope": scope, "n_months": len(months),
        "r_level": corr(lv_pw, lv_ml),
        "r_yoy": corr([a for a, _ in yoy], [b for _, b in yoy]) if len(yoy) >= 6 else None,
        "direction_hit": round(sum(hits) / len(hits), 3) if hits else None,
        "mape_nowcast": round(sum(errs) / len(errs), 2) if errs else None,
        "details": {"months": f"{months[0][0]}-{months[0][1]:02d}..{months[-1][0]}-{months[-1][1]:02d}",
                    "n_yoy": len(yoy), "nowcast_last6": sample[-6:]},
    }
    log.info("검증 %-6s n=%d r_level=%s r_yoy=%s 방향일치=%s nowcast MAPE=%s%%", scope, res["n_months"],
             res["r_level"], res["r_yoy"], res["direction_hit"], res["mape_nowcast"])
    return res


def main() -> int:
    sb = create_client(os.environ["SUPABASE_URL"], os.environ["SUPABASE_SERVICE_KEY"])
    codes = MAJOR6 + EXTRA
    sync_daily(sb, codes)
    daily = load_daily(sb, codes)

    scopes = {"JP6": MAJOR6,
              # 검증용 비교: 川崎 제외(소형·추정 노이즈), 東京+横浜 합산(도쿄만 내 귀속 혼선 확인)
              "JP5": [c for c in MAJOR6 if c != "JPKWS"], "KEIHIN": ["JPTYO", "JPYOK"],
              **{c: [c] for c in codes}}
    for scope, cs in scopes.items():
        series = combine(daily, cs) if all(daily[c] for c in cs) else {}
        idx = compute_index(series)
        if not idx:
            log.warning("%s: 지수 산출 불가(데이터 없음)", scope)
            continue
        now = datetime.now(timezone.utc).isoformat()
        rows = [{**r, "scope": scope, "updated_at": now} for r in idx if r["obs_date"] >= "2020-01-01"]
        upsert_chunks(sb, "mjpi_daily", rows, "scope,obs_date")
        last = max(idx, key=lambda r: r["obs_date"])
        log.info("MJPI %-6s %s = %s (전년비 %s%%, 기준 %s년)", scope, last["obs_date"], last["mjpi"], last["yoy_pct"], last["baseline_years"])
        v = validate(sb, daily, scope, cs)
        sb.table("mjpi_validation").insert(v).execute()
    return 0


if __name__ == "__main__":
    sys.exit(main())
