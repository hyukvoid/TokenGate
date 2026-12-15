# Phase 2 Redis 최적화 벤치마크 리포트 (`phase2` vs `phase1`)

> **측정 일시:** 2026-12-15 (KST)
> **실행 프로필:** `gateway-api` (`--spring.profiles.active=phase2`, `-Xms512m -Xmx512m -XX:+UseG1GC -XX:MaxGCPauseMillis=100`, HikariCP `max-pool-size=20`) + `mock-llm` (`-Xms256m -Xmx256m`, Virtual Threads)
> **핵심 변경점:** 정적 API Key 메타 캐시(Stampede 방어) + Lua Script 원자적 RPM/TPM/잔액 예약·멱등 정산 + 10초 주기 Write-Back 배치(요청 경로 `api_keys` 행 락 제거) + 프롬프트 캐시(`temperature == 0`, `<= 16KB`, `volatile-lru`). (`usage_logs` 단건 동기 INSERT는 Phase 3 비교를 위해 의도적으로 유지)

---

## 1. Phase 1 vs Phase 2 핵심 비교 (`02-steady`, 200 VU, 5분)

| 지표 카테고리 | 세부 지표 | Phase 1 (Baseline) | Phase 2 (Redis) | 변화량 (개선 폭) |
| :--- | :--- | :---: | :---: | :---: |
| **Throughput** | `Total Requests (5m)` | `53,950` | **`286,817`** | **+431.6% (5.32×)** |
| **Throughput** | `TPS (req/s)` | `174.97` | **`879.81`** | **+402.8% (5.03×)** |
| **Latency** | `P50 (ms)` | `1,092.95` | **`199.30`** | **-81.8%** |
| **Latency** | `P95 (ms)` | `1,671.02` | **`316.77`** | **-81.0%** |
| **Latency** | `P99 (ms)` | `2,118.66` | **`460.87`** | **-78.2%** |
| **Reliability** | `HTTP 5xx Rate` | `0.00%` (`0`) | **`0.00%` (`0`)** | 유지 |
| **DB Pool** | `HikariCP Active / Pending (Max)` | `20 / 179` | `20 / 164` | 동기 `usage_logs` INSERT로 병목 이동 |
| **JVM Memory** | `Heap Used Max / Max (MB)` | `374.04 / 512` | `430.55 / 512` | 5배 TPS 증가에도 안정 범위 |
| **JVM GC** | `GC Pause Max (ms)` | `20.0` | `21.0` | `< 25ms` 유지 |
| **MySQL CPU** | `MySQL Container CPU Max (%)` | `85.23%` | **`182.47%`** | 2 vCPU 포화 (초당 ~880건 단건 INSERT) |
| **MySQL Lock** | `InnoDB Row Lock Waits (건)` | `10,451` | **`669`** | **-93.6%** |
| **MySQL Lock** | `누적 Row Lock Wait Time (ms)` | `3,034,774` | **`72,528`** | **-97.6%** |
| **Redis** | `Ops/sec Max / Mem Max (MB)` | N/A | `9,387 / 34.27 MB` | `512 MB` 상한 대비 `6.7%` 사용 |
| **Redis** | `Evicted Keys (volatile-lru)` | N/A | **`0`** | 잔액 키 축출 0건 |
| **Prompt Cache** | `Hit Rate (temperature=0 풀)` | N/A | **`99.92%`** | `137,703` HIT / `108` MISS |
| **Kafka** | `Consumer Lag` | N/A | N/A | Phase 3 도입 예정 |

---

## 2. Phase 2 전체 시나리오 상세 실측표

| 시나리오 | Total Reqs | TPS (req/s) | P50 / P95 / P99 (ms) | HTTP 5xx | HikariCP Active / Pending | InnoDB Row Lock Waits (Avg ms) | MySQL CPU Max | Redis Ops/s (Mem) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `01-warmup` (0→50 VU, 2m) | `58,095` | `376.97` | `54.7 / 74.7 / 93.1` | `0` | `19 / 0` | `191` (`87.7ms`) | `152.09%` | `7,717` (`8.1 MB`) |
| `02-steady` (200 VU, 5m) | `286,817` | **`879.81`** | **`199.3 / 316.8 / 460.9`** | `0` | `20 / 164` | `669` (`108.4ms`) | **`182.47%`** | `9,387` (`34.3 MB`) |
| `03-spike` (50→500→50 VU, 4m) | `205,840` | **`837.05`** | **`484.0 / 709.8 / 1,250.8`** | **`0`** (Phase 1: `170`) | `20 / 164` | `528` (`104.8ms`) | `173.82%` | `8,908` (`32.0 MB`) |

- **데이터 정합성 확인:**
  - 전체 HTTP 200 성공 요청 수: `58,088 + 286,764 + 205,809 = 550,661`건
  - MySQL `usage_logs` 적재 건수: `412,958 (COMPLETED) + 137,703 (CACHE_HIT) = 550,661`건 (**100.00% 일치, 유실/중복 0건**).
  - *참고:* 전체 550,752건 중 HTTP 5xx는 `0`건이며, `0.01~0.02%`(총 91건)의 `Other`는 로컬 Docker 호스트 포트 고갈/종료 시점 클라이언트 소켓 리셋에 해당한다.

---

## 3. 병목 이동 분석 (Phase 3 진입 근거)

1. **Hot Key 행 락 병목 해소 완료:**
   - 요청 경로에서 `SELECT ... FOR UPDATE`를 제거하고 Redis Lua 원자 연산 + 10초 Write-Back으로 분리함으로써 누적 Row Lock 대기 시간이 **`3,034초 → 72초(-97.6%)`**로 급감했고, `03-spike`에서 Phase 1에 발생했던 170건의 5xx 타임아웃이 **`0건`**으로 사라졌다.
   - 잔여 669건의 소규모 락 대기는 `usage_logs.api_key_id` FK 검증 시 획득되는 공유 락과 10초 주기 Write-Back 배치의 `UPDATE api_keys` 간 순간 경합에서 비롯된다.
2. **새로운 병목: `usage_logs` 단건 동기 INSERT (MySQL CPU `182.47%` 포화):**
   - TPS가 5배(`~880 req/s`)로 급증하면서 매 요청마다 수행되는 단건 `usage_logs` 동기 `INSERT` + 트랜잭션 커밋이 MySQL 2 vCPU를 `182.47%`까지 포화시키고 `HikariCP Pending = 164`를 다시 유발하고 있다.
   - **Phase 3 결론:** `usage_logs` 쓰기와 `api_keys` 원장 갱신을 Kafka로 비동기 분리하고 `billing-worker`에서 **JDBC Bulk Insert**로 전환하면, 게이트웨이의 DB 의존성과 MySQL CPU 포화를 근본적으로 해소할 수 있다.

---

## 4. 원본 아티팩트
- `load-test/results/phase2-01-warmup-summary.json`, `phase2-01-warmup-obs.json`
- `load-test/results/phase2-02-steady-summary.json`, `phase2-02-steady-obs.json`
- `load-test/results/phase2-03-spike-summary.json`, `phase2-03-spike-obs.json`
