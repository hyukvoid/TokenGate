# Phase 3 Kafka 비동기 파이프라인 & JDBC Bulk Insert 벤치마크 리포트 (`phase1` → `phase2` → `phase3`)

> **측정 일시:** 2026-12-15 (KST)
> **실행 프로필:**
> - `gateway-api` (`--spring.profiles.active=phase3`, `-Xms512m -Xmx512m -XX:+UseG1GC -XX:MaxGCPauseMillis=100`)
> - `billing-worker` (`--spring.profiles.active=jdbc-bulk`, `-Xms384m -Xmx384m -XX:+UseG1GC`, `concurrency=3`, `max.poll.records=500`)
> - `mock-llm` (`-Xms256m -Xmx256m`, Virtual Threads)
> **핵심 변경점:** Phase 2의 동기 `usage_logs` INSERT와 10초 Write-Back 배치를 제거하고 Kafka(`llm.usage.events`, 6파티션, 키=`api_key_id`, `lz4`)로 비동기 발행 + 3단계 Fallback 방어 + `billing-worker` JDBC Bulk Insert(`rewriteBatchedStatements=true&useServerPrepStmts=false`)로 원장 동기화 완전 이관.

---

## 1. Phase 1 → Phase 2 → Phase 3 누적 비교 (`02-steady`, 200 VU, 5분)

| 지표 카테고리 | 세부 지표 | Phase 1 (Baseline) | Phase 2 (Redis) | Phase 3 (Kafka + Bulk) | Phase 1 대비 개선 |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **Throughput** | `Total Requests (5m)` | `53,950` | `286,817` | **`557,792`** | **+933.9% (10.34×)** |
| **Throughput** | `TPS (req/s)` | `174.97` | `879.81` | **`1,768.05`** | **+910.5% (10.10×)** |
| **Latency** | `P50 (ms)` | `1,092.95` | `199.30` | **`90.21`** | **-91.7%** |
| **Latency** | `P95 (ms)` | `1,671.02` | `316.77` | **`142.28`** | **-91.5%** |
| **Latency** | `P99 (ms)` | `2,118.66` | `460.87` | **`188.56`** | **-91.1%** |
| **Spike TPS** | `03-spike TPS (req/s)` | `165.21` | `837.05` | **`1,815.17`** | **+998.7% (10.99×)** |
| **Spike P99** | `03-spike P99 (ms)` | `6,834.86` | `1,250.76` | **`386.76`** | **-94.3%** |
| **Reliability** | `HTTP 5xx (Steady / Spike)` | `0 / 170` | `0 / 0` | **`0 / 0`** | **5xx 0건 유지** |
| **DB Pool** | `gateway-api HikariCP Active / Pending` | `20 / 179` | `20 / 164` | **`1 / 0`** | **Pending 100% 해소** |
| **DB Pool** | `billing-worker HikariCP Active / Pending` | N/A | N/A | **`3 / 0`** | 3 컨슈머 스레드 경합 없음 |
| **JVM Memory** | `gateway-api Heap Used Max / Max (MB)` | `374.04 / 512` | `430.55 / 512` | `457.62 / 512` | 10× TPS에서도 OOM 없음 |
| **JVM GC** | `gateway-api GC Pause Max (ms)` | `20.0` | `21.0` | **`20.0`** | `< 25ms` 안정 유지 |
| **MySQL CPU** | `MySQL Container CPU Max (%)` | `85.23%` | `182.47%` | **`129.05%`** | 2× 쓰기량에도 CPU -53%p 절감 |
| **MySQL Lock** | `InnoDB Row Lock Waits (건 / ms)` | `10,451 / 3,034,774` | `669 / 72,528` | **`0 / 0`** | **행 락 대기 0건 달성** |
| **Redis** | `Ops/sec Max / Mem Max / Evicted` | N/A | `9,387 / 34.3 MB / 0` | `17,853 / 65.0 MB / 0` | `volatile-lru` 축출 0건 |
| **Kafka** | `Peak Consumer Lag / Lag 0 해소 시간` | N/A | N/A | **`1,937 msgs / 3.05s`** | 부하 종료 후 3초 내 완전 해소 |

---

## 2. Phase 3 전체 시나리오 상세 실측표

| 시나리오 | Total Reqs | TPS (req/s) | P50 / P95 / P99 (ms) | HTTP 5xx | Gateway HikariCP | Billing HikariCP | InnoDB Row Lock | MySQL CPU Max | Peak Lag (Drain Time) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `01-warmup` (0→50 VU, 2m) | `77,712` | `633.68` | `43.5 / 61.7 / 83.5` | `0` | `1 / 0` | `1 / 0` | `0` | `60.29%` | `491` (`1.79s`) |
| `02-steady` (200 VU, 5m) | `557,792` | **`1,768.05`** | **`90.2 / 142.3 / 188.6`** | `0` | **`1 / 0`** | `3 / 0` | **`0`** | `129.05%` | `1,937` (**`3.05s`**) |
| `03-spike` (50→500→50 VU, 4m) | `479,568` | **`1,815.17`** | **`196.7 / 284.2 / 386.8`** | `0` | **`2 / 0`** | `3 / 0` | **`0`** | `104.27%` | `1,323` (**`1.73s`**) |

- **111만 건 비동기 파이프라인 무손실 정합성 검증:**
  - 전체 HTTP 200 성공 요청 수: `77,712 + 557,486 + 479,451` = **`1,114,649`건**
  - `billing-worker`가 Kafka에서 소비해 MySQL `usage_logs`에 적재한 총 건수: `835,806 (COMPLETED) + 278,843 (CACHE_HIT)` = **`1,114,649`건**
  - `failed_events`: **`0`건** — **유실 0건, 중복 0건 (100.000% 일치).**

---

## 3. 10만 건 적재 방식 비교 (`jpa-saveall` vs `jdbc-bulk`, `T3-4`)

동일 MySQL 8.4 컨테이너, 배치 크기 `500`건 × `200`배치 = **100,000건** 적재 실측 (`BulkInsertComparisonTest`):

| 적재 모드 (Profile) | 대상 건수 | 총 소요 시간 (ms) | 처리량 (rows/sec) | 상대 속도 | 비고 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`jpa-saveall`** | `100,000` | `76,944 ms` (`76.94s`) | `1,299.6 rows/s` | `1.00×` | `GenerationType.IDENTITY`로 Hibernate JDBC 배칭 비활성화 → 10만 회 개별 INSERT |
| **`jdbc-bulk`** | `100,000` | **`6,106 ms`** (`6.11s`) | **`16,377.3 rows/s`** | **`12.60×`** | `rewriteBatchedStatements=true&useServerPrepStmts=false` Multi-row Bulk Insert |

---

## 4. `T3-6` 클라이언트 `Idempotency-Key` 재시도 멱등성 검증 결과

`Phase3IdempotencyIntegrationTest` (Testcontainers MySQL 8.4 + Redis 7.4 + Kafka Native 3.8.0):

| 테스트 시나리오 | 검증 내용 | 결과 |
| :--- | :--- | :---: |
| **순차 재시도** (`sequentialRetryWithSameIdempotencyKeyReplaysWithoutDoubleBilling`) | 동일 `Idempotency-Key` 2회 전송 → 1회차 `200 OK`, 2회차 `200 OK` + `X-Idempotency-Replayed: true`, 업스트림 호출 `1회`, 잔액 차감 `1회` | **PASSED** |
| **동시 10스레드 경합** (`concurrent10ThreadsWithSameIdempotencyKeyExecuteUpstreamExactlyOnce`) | 동일 `Idempotency-Key` 동시 10건 발송 → 1건 `200 OK`, 9건 `409 Conflict` (`IDEMPOTENCY_CONFLICT`), 업스트림 호출 정확히 `1회` | **PASSED** |
| **실패 후 안전 재시도** (`failedRequestReleasesIdempotencyLockSoRetrySucceeds`) | 1회차 업스트림 `503` 실패 시 `__IN_PROGRESS__` 락 즉시 해제 → 동일 `Idempotency-Key` 재시도 시 `200 OK` 정상 성공 | **PASSED** |

---

## 5. `T3-7` Phase 2↔3 전환·롤백 및 전 계좌 1,002개 잔액 대사 검증 결과

실행 스크립트: `scripts/verify-phase2-phase3-cutover.ps1` + `scripts/reconcile-balances.ps1`

| 전환 단계 | 트래픽 | 검사 계좌 수 | MySQL 원장 불일치 (오차) | Redis-MySQL 불일치 (검사 키 / 오차) | 대사 판정 |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **Stage A (`phase2`)** | 300건 (Hot+Normal+Cache) | `1,002` | **`0건 (0 micros)`** | **`0건` (`41키 / 0 micros`)** | **PASS** |
| **Stage B (Cutover `phase2 → phase3`)** | 300건 + `Idempotency-Key` 재시도 20건 (`X-Idempotency-Replayed: true` 20/20) | `1,002` | **`0건 (0 micros)`** | **`0건` (`41키 / 0 micros`)** | **PASS** |
| **Stage C (Rollback `phase3 → phase2`)** | 200건 (Kafka Lag 0 확인 후 롤백) | `1,002` | **`0건 (0 micros)`** | **`0건` (`41키 / 0 micros`)** | **PASS** |

- **최종 원장 행 수 검증:** `usage_logs = 800건` (`300 + 300 + 200`, 20건의 `Idempotency-Key` 재시도는 중복 과금·중복 적재 없이 완전 제외).

---

## 6. 원본 아티팩트
- `load-test/results/phase3-01-warmup-summary.json`, `phase3-01-warmup-obs.json`
- `load-test/results/phase3-02-steady-summary.json`, `phase3-02-steady-obs.json`
- `load-test/results/phase3-03-spike-summary.json`, `phase3-03-spike-obs.json`
- `scripts/reconcile-balances.ps1`, `scripts/verify-phase2-phase3-cutover.ps1`
