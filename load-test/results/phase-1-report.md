# Phase 1 Baseline 벤치마크 리포트 (`phase1`)

> **측정 일시:** 2026-12-15 (KST)
> **실행 프로필:** `gateway-api` (`--spring.profiles.active=phase1`, `-Xms512m -Xmx512m -XX:+UseG1GC -XX:MaxGCPauseMillis=100`, HikariCP `max-pool-size=20`, `connection-timeout=5000ms`) + `mock-llm` (`-Xms256m -Xmx256m`, Virtual Threads)
> **인프라:** Docker Compose 로컬 (`mysql:8.4` 1.5GiB / `innodb_buffer_pool_size=768M`, `redis:7.4`, `kafka:3.9.0`, `prometheus`, `grafana`)
> **트래픽 조건:** Hot Key 2개 20% + 일반 Key 998개 80%, `mock_options={delay_ms: 30, jitter_ms: 10}`, `max_tokens=64`, 캐시/비동기 미적용 (순수 동기 RDB + `SELECT ... FOR UPDATE` 행 락)

---

## 1. 시나리오별 정량 실측 결과

| 지표 카테고리 | 세부 지표 | `01-warmup` (0→50 VU, 2m) | `02-steady` (200 VU, 5m) | `03-spike` (50→500→50 VU, 4m) |
| :--- | :--- | :---: | :---: | :---: |
| **Throughput** | `Total Requests` | `19,666` | `53,950` | `40,683` |
| **Throughput** | `TPS (req/s)` | `158.78` | **`174.97`** | `165.21` |
| **Latency** | `Avg (ms)` | `156.53` | `1,139.76` | `2,310.49` |
| **Latency** | `P50 / P95 / P99 (ms)` | `108.81 / 465.29 / 794.47` | **`1,092.95 / 1,671.02 / 2,118.66`** | **`2,557.34 / 3,463.49 / 6,834.86`** |
| **Latency** | `Max (ms)` | `1,860.20` | `3,629.77` | `12,045.11` |
| **Reliability** | `Error Rate (%)` | `0.00%` (`0` err) | `0.00%` (`0` err) | **`0.42%`** (`170` HTTP 5xx) |
| **DB Pool** | `HikariCP Active / Pending (Max)` | `20 / 28` | **`20 / 179`** | **`20 / 179`** |
| **JVM Memory** | `Heap Used Max / Max (MB)` | `340.23 / 512` | `374.04 / 512` | `359.19 / 512` |
| **JVM GC** | `GC Pause Max (ms) / Total Count` | `20.0 / 23` | `20.0 / 66` | `5.0 / 97` |
| **MySQL CPU** | `MySQL Container CPU Max (%)` | `74.08%` | **`85.23%`** | `77.61%` |
| **MySQL Lock** | `InnoDB Row Lock Waits (건)` | `3,576` | **`10,451`** | `7,857` |
| **MySQL Lock** | `InnoDB Row Lock Avg / Max (ms)` | `239.09 / 851` | **`290.38 / 851`** | **`308.66 / 8,462`** |
| **MySQL Lock** | `누적 Row Lock Wait Time (ms)` | `854,999` | **`3,034,774`** | `2,425,180` |
| **Kafka** | `Consumer Lag` | N/A | N/A | N/A |

- **데이터 정합성 확인:** 전체 HTTP 200 성공 요청 수 `19,666 + 53,950 + 40,513 = 114,129`건 == `SELECT COUNT(*) FROM usage_logs` **`114,129`건** (누락/중복 0건).

---

## 2. 핵심 병목 원인 분석 (Phase 2~3 최적화 근거)

1. **InnoDB 행 락 경합 (Hot Key 직렬화):**
   - `Phase1SyncCompletionService`가 `SELECT ... FROM api_keys WHERE id = ? FOR UPDATE` 락을 잡은 상태에서 외부 HTTP(`mock-llm`, 평균 35ms)까지 동기 대기한다.
   - 그 결과 `02-steady`(5분) 동안만 **10,451회의 Row Lock 대기**(평균 `290.38ms`, 누적 **3,034초**)가 발생했고, `03-spike`에서는 단일 행 락 대기 최대 **`8,462ms`**까지 치솟았다.
2. **HikariCP 커넥션 풀 완전 포화 및 5xx 타임아웃:**
   - 20개의 DB 커넥션이 업스트림 I/O + 행 락 대기로 점유되면서, `02-steady`와 `03-spike` 모두 `HikariCP Active = 20`, **`HikariCP Pending = 179`**(Tomcat 기본 200 스레드 중 199개가 DB 커넥션에 묶임)로 포화되었다.
   - 처리량은 `~175 TPS`에서 하드 캡에 걸렸고, `03-spike`(500 VU)에서는 오히려 `165.21 TPS`로 역행하며 5초 커넥션 획득 타임아웃(`5xx` 170건, `0.42%`)이 발생했다.
3. **동기 `usage_logs` 집계 + 단건 INSERT 부하:**
   - 매 요청마다 최근 1분 `usage_logs` 범위 집계 + 단건 JPA `save()`가 수행되어 MySQL CPU가 최대 **`85.23%`**까지 상승했다.

---

## 3. 원본 아티팩트
- `load-test/results/phase1-01-warmup-summary.json`, `phase1-01-warmup-obs.json`
- `load-test/results/phase1-02-steady-summary.json`, `phase1-02-steady-obs.json`
- `load-test/results/phase1-03-spike-summary.json`, `phase1-03-spike-obs.json`
