# PortWatch 수집 · MPCI/MJPI 산출 파이프라인 (v2)

## 흐름 (Collect — Daily → `portwatch` 잡)

1. `scripts/fetch_portwatch.py` — 해협(초크포인트) 일별 (변경 없음)
2. `scripts/compute_mpci.py` — EconDB 현재지수 (변경 없음)
3. `scripts/collect_portwatch.py` — **PortWatch 항만 일별 단일 수집** (MPCI 감시 항만 ∪ MJPI 일본 항만, 항만당 1회)
4. `scripts/fetch_portwatch_ports.py` — MPCI PortWatch 역사지수 + final_mpci (DB만 읽음)
5. `scripts/mjpi.py` — MJPI 산출 · 공개 게이트 · MLIT 검증 (DB만 읽음)
6. `scripts/pipeline_health.py` — 단계 결과를 모아 잡 성공/실패 판정

잡에는 `concurrency: portwatch-pipeline-writes` 가 걸려 있고, 각 스크립트는 쓰기 전에 DB 리스 잠금(`mpci_try_lock`)을 잡는다.

## 수집 규칙

| 항목 | 동작 |
|---|---|
| 날짜 | ArcGIS epoch ms · ISO 날짜 · ISO 타임스탬프 모두 `portwatch/dates.py` 하나로 정규화 (UTC) |
| 요청 | 모든 PortWatch 호출은 `portwatch/client.py` 한 곳 (카탈로그 포함) |
| 429 | HTTP 429 와 HTTP 200 + JSON `error.code=429` 모두 인식. Retry-After(초·HTTP 날짜·본문 "Retry after N sec") 해석, 깨진 값은 최소 60초 |
| 일시 오류 | 5xx · 408 · JSON 500 · 타임아웃 · 연결 오류 · 깨진 본문 → 지수 백오프(5→10→20초, 최대 60초) |
| 예산 | 요청당 최대 4회, 실행당 재시도 30회, API 작업 25분. 넘으면 해당 항만만 실패 처리 |
| 서킷 브레이커 | 연속 3회 실패 또는 429 재시도 소진 시 열림 → 120초 후 1회 시험 요청(실행당 최대 2번) |
| 간격 | 요청 간 최소 2초, 429 이후 10초 이상(최대 60초)으로 늘림 |
| 우선순위 | JP5(東京·横浜·名古屋·大阪·神戸) → 기타 일본 → MPCI 항만 |
| 증분 | 최근 45일은 매번 다시 받음(PortWatch 가 약 4주 전 데이터까지 고침) + 누락 구간(앞쪽 · 중간 · 핵심 값 NULL 행)만 복구 |
| 원천 결측 | 요청했는데도 없던 날짜는 7일간 재요청하지 않음 (`portwatch_missing_dates`) |
| 검증 | 날짜 · portid 불일치 · 음수 · NaN/Inf · 소수 입항수 · 상충 중복 → 저장하지 않고 사유 기록. NULL 은 NULL 로 저장 |
| 매핑 | LOCODE 정확 일치 1건 또는 `PORTWATCH_PORT_MAP` 수동 지정만 사용. 퍼지 매핑 폐기, 같은 portid 공유 시 둘 다 제외 |

## 지수 규칙

* **결측 ≠ 0**: 물량·입항수가 없으면 그 날은 계산에서 빠진다. 0 은 실제 0 일 때만.
* **MPCI 역사지수**: 현재·직전 14일 창이 모두 차 있고 최신 데이터가 21일 이내일 때만 갱신. 아니면 지수 값 유지(마지막 정상값) + `portwatch_quality_status` 만 갱신. 컨테이너 입항수가 없을 때 전체 입항수로 대체하지 않는다.
* **MJPI 공식 공개(`mjpi_publication`)**: 28일 창 완전 + 3개 기준연도 모두 유효(완전한 28일 창, 물량 > 0) + 최신 관측 21일 이내 + 기존 공개값보다 과거가 아님. 하나라도 어기면 공개값 유지, `gate_status=hold` 와 사유 기록.
* 재현성: `mjpi_publication.input_hash` = 입력 시계열 + 산식 버전(`calc_version`) 해시.

## 모니터링 위치

| 테이블 | 내용 |
|---|---|
| `portwatch_port_status` | 항만별 마지막 상태 · 오류 · 데이터 최신일 · 커버리지 · 누락일 · 요청/재시도 수 · 마지막 성공 시각 |
| `mpci_pipeline_runs` | 실행별 요약(JSON): 실패 항만, 요청 통계, 게이트 결과 |
| `mjpi_publication` | 범위별 공식 MJPI + 최근 게이트 판정 |
| 워크플로 아티팩트 `portwatch-pipeline-reports` | 위 리포트 JSON |

## 배포 전 필수

1. Supabase SQL Editor 에서 `schema_v8_portwatch_resilience.sql` 실행 (재실행 안전)
2. LOCODE 로 안 잡히는 항만은 `portwatch/manual_map.py` 의 검수 매핑을 쓴다 (CNSHA→Shanghai, CNNGB→Ningbo, CNQIN→Qingdao, INNSA→Nhava Sheva, SGSIN→Singapore, MYPKG→Port Klang, USNYC→New York-New Jersey, JPHKT→Hakata). USLGB 는 USLAX 와 같은 PortWatch 항만(LA-롱비치)이라 따로 수집하지 않는다(`alias:USLAX`). 예전 매핑(예: SGSIN→Serangoon)으로 쌓인 행은 수집 창 안에서 새 portid 로 덮어쓴다
3. 첫 실행 시 `mjpi_daily` 의 v1 행(결측을 0으로 계산한 행 포함)은 v2 값으로 다시 쓰이고, v1 전용 행은 지워진다

## 로컬 테스트

```bash
pip install -r requirements-dev.txt
python -m pytest tests/unit -q
# 통합 테스트: 일회용 Postgres + PostgREST 필요 (.github/workflows/regression.yml 참고)
```
