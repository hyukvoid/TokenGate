# TokenGate

> **LLM API 게이트웨이 도메인에서 대용량 트래픽 병목(InnoDB 행 락, 캐시 스탬피드, 동기 DB 쓰기, 장기 SSE 커넥션 스레드·힙, 장애 전파)을 Phase 1 → Phase 6까지 단계별로 재현하고, 정량 벤치마크와 100-Case 실사용 내구성 검증으로 해결 과정을 증명한 백엔드 아키텍처 실험실**

![Java 25](https://img.shields.io/badge/Java-25%20LTS-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot 4.2](https://img.shields.io/badge/Spring%20Boot-4.2.0-6DB33F?logo=springboot&logoColor=white)
![MySQL 8.4](https://img.shields.io/badge/MySQL-8.4-4479A1?logo=mysql&logoColor=white)
![Redis 7.4](https://img.shields.io/badge/Redis-7.4%20(volatile--lru)-DC382D?logo=redis&logoColor=white)
![Kafka 3.9](https://img.shields.io/badge/Apache%20Kafka-3.9%20KRaft-231F20?logo=apachekafka&logoColor=white)
![Verification](https://img.shields.io/badge/100--Case%20Verification-100%2F100%20PASS-brightgreen)

---

## 1. 한눈에 보는 아키텍처

단일 `main` 브랜치에서 `Spring Profile (phase1 ~ phase5)` + 전략 패턴으로 모든 진화 단계를 공존시켜, 동일한 k6 부하 시나리오와 고정 리소스 상한(`gateway-api -Xmx512m`, `MySQL 2 vCPU / 1GB`, `Redis 512MB`) 아래 각 아키텍처 변경의 독립적인 개선 효과를 정량 비교할 수 있습니다.

```mermaid
flowchart LR
    Client["Client / k6 Load Generator"] -->|"HTTP/1.1 JSON & SSE\n(X-Request-Id, Idempotency-Key)"| GW["gateway-api (:8080)\nSpring MVC + Java 25 Virtual Threads"]

    GW -->|"Auth Cache / Prompt Cache\nLua Atomic RPM·TPM·Credit"| Redis[("Redis 7.4\n512MB, volatile-lru")]
    GW -->|"Circuit Breaker (Resilience4j)\nDirect HttpClient HTTP/1.1"| P1["mock-llm-primary (:8090)"]
    GW -.->|"CB OPEN / 429·503 Fallback"| P2["mock-llm-backup (:8091)"]

    GW -->|"Async UsageEvent\nkey=api_key_id (6 Partitions)"| Kafka[("Apache Kafka 3.9\nKRaft")]
    GW -.->|"Tier 2/3 Fallback\nRedis List -> Local NDJSON"| Redis

    Kafka -->|"Batch Consumer (500)"| BW["billing-worker (:8081)\nJDBC Bulk Insert"]
    BW -->|"Idempotent Ledger Update\n(request_id UNIQUE)"| MySQL[("MySQL 8.4\nInnoDB")]
    BW -.->|"Poison / Exhausted -> DLQ"| DLQ[("llm.usage.dlq\n-> failed_events")]

    Prom["Prometheus (:9090)"] -->|"5s Scrape"| GW
    Prom --> BW
    Grafana["Grafana (:3000)"] --> Prom
```

### 멀티모듈 구성
| 모듈 | 포트 | 책임 및 핵심 설계 |
| :--- | :---: | :--- |
| **`gateway-api`** | `:8080` | OpenAI 호환 `/v1/chat/completions`(JSON/SSE), `/v1/usage/summary`, Flyway(`V1` 스키마·`V2` 1,002계좌 시딩), Redis Lua 원자적 한도·잔액 예약/정산, SSE G1 Old Gen Bulkhead, Resilience4j Circuit Breaker, 3단계 Kafka Fallback |
| **`billing-worker`** | `:8081` | `llm.usage.events` 배치 소비, `jpa-saveall` vs `jdbc-bulk` 전환 스위치, `request_id UNIQUE` 기반 멱등 과금, 단건 격리 및 `llm.usage.dlq` → `failed_events` 영속화 |
| **`mock-llm`** | `:8090` / `:8091` | 결정론적 지연(`delay_ms`), SSE 토큰 스트리밍(`token_interval_ms`), 중도 단절(`drop_after_tokens`), 실시간 장애 주입(`/mock/admin/faults`) |
| **`load-test`** | - | k6 공통 부하 스크립트(`01-warmup`, `02-steady`, `03-spike`, `04-sse-concurrency`, Chaos 3종, 10분 Soak) 및 Phase 1~6 측정 원본 스냅샷 |

---

## 2. 핵심 정량 성과 (Phase 1 → Phase 5)

### 2.1 JSON API 처리량 및 병목 해소 (`02-steady`: 200 VU / 5분, `03-spike`: 50→500→50 VU / 4분)
| 지표 | Phase 1 (동기 RDB + `FOR UPDATE`) | Phase 2 (+ Redis Lua · Prompt Cache) | Phase 3 (+ Kafka · JDBC Bulk) | 최종 개선 폭 |
| :--- | :---: | :---: | :---: | :---: |
| **Steady TPS (req/s)** | `174.97` | `879.81` (`5.03×`) | **`1,768.05`** | **+910.5% (`10.10×`)** |
| **Spike TPS (req/s)** | `165.21` | `837.05` (`5.07×`) | **`1,815.17`** | **+998.7% (`10.99×`)** |
| **Steady P50 / P99 (ms)** | `1,093.0 / 2,118.7` | `199.3 / 460.9` | **`90.2 / 188.6`** | **P99 -91.1%** |
| **Spike P99 (ms) / HTTP 5xx** | `6,834.9 ms` / `170건` | `1,250.8 ms` / `0건` | **`386.8 ms` / `0건`** | **P99 -94.3% · 5xx 0건** |
| **`gateway-api` HikariCP Active / Pending** | `20 / 179` (포화) | `20 / 164` | **`1 / 0`** (Spike `2 / 0`) | **Pending 100% 제거** |
| **InnoDB Row Lock Waits (5분)** | `10,451건` (`3,034.8s`) | `669건` (`72.5s`) | **`0건` (`0 ms`)** | **행 락 경합 0건** |
| **Kafka Peak Lag / Drain** | N/A | N/A | **`1,937 msgs / 3.05s`** | **유실·중복 0건** (`1,114,649 == 1,114,649`) |

### 2.2 배치 적재 & 장기 SSE 스트리밍 최적화
| 비교 영역 | Before | After | 개선 폭 |
| :--- | :---: | :---: | :---: |
| **10만 건 DB 적재** (`billing-worker`, batch 500) | `jpa-saveall`: `76,944 ms` (`1,300 rows/s`) | **`jdbc-bulk`**: **`6,106 ms` (`16,377 rows/s`)** | **`12.60×` 고속** |
| **1,000 동시 SSE TTFT P50** (`-Xmx512m`) | `thread-platform` (200+200): `8,314.8 ms` | **`thread-virtual`** (Java 25 VT): **`93.4 ms`** | **`89.0×` 단축** (`-98.9%`) |
| **Live OS Platform Threads Max** | `369`개 | **`135`개** (JFR 피닝 `0`건) | **`-63.4%`** |
| **Chaos 3종 (503 폭주 · Kafka/Redis 중단 · SSE 500 이탈)** | - | CB `2.02s` 오픈 `0.00%` 에러 · 유실 `0`건 · `active_sse=0` | **전 항목 PASS** |

---

## 3. Phase 6: 100-Case 실사용 내구성 검증 (`TC-001` ~ `TC-100`)

단순 해피패스 테스트를 넘어 **보안·경계값, 100스레드 동시성, Redis 메모리 포화, Kafka/DLQ, SSE 수명주기, 회색 장애(3.5s Slow Call), Toxiproxy 네트워크 지옥(Blackhole/1KB/s/Slicer/Flapping), Graceful Shutdown, 20만 건 Online DDL, 10분 Soak, 복합 장애, 1,002계좌 전수 대사**까지 10개 영역 × 10건 = **총 100건**을 `@Disabled`/스킵 **0건**으로 검증했습니다.

> **정직한 1차 실행 원칙:** 사전 코드 보강 없이 최초 실행 스냅샷(`Run 1`)을 불변 보존하고, 실패 케이스는 테스트 기대값을 느슨하게 바꾸지 않고 **실제 애플리케이션 코드·설정을 수정**한 뒤 전 모듈 회귀 테스트(`./gradlew test`)까지 통과시켰습니다.

| 구분 | 대상 범위 | 1차 실행 (Run 1) | 1차 실패 | 최종 실행 (Final) | 원본 증빙 스냅샷 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **Tier 1** (JUnit 5 + Testcontainers) | `TC-001` ~ `TC-070` | `66 / 70 PASS` | 4 | **`70 / 70 PASS`** | [`tier1-run1-raw.json`](./load-test/results/verification/tier1-run1-raw.json) → [`tier1-run-final-raw.json`](./load-test/results/verification/tier1-run-final-raw.json) |
| **Tier 2** (Docker + Toxiproxy + k6 + Live Chaos) | `TC-071` ~ `TC-100` | `17 / 30 PASS` | 13 | **`30 / 30 PASS`** | [`tier2-run1-raw.json`](./load-test/results/verification/tier2-run1-raw.json) → [`tier2-run-final-raw.json`](./load-test/results/verification/tier2-run-final-raw.json) |
| **전체 합계** | **`TC-001` ~ `TC-100`** | **`83 / 100 PASS`** | **17** | **`100 / 100 PASS`** | **[`VERIFICATION_REPORT.md`](./VERIFICATION_REPORT.md)** |

### 100-Case 검증으로 발굴·조치한 대표 프로덕션 결함 5선
1. **Java 25 Virtual Threads + Spring `RestClient` (`JdkClientHttpRequestFactory`) 콜드 버스트 데드락 (`TC-083`, `TC-084`, `TC-091`)**
   - `jcmd Thread.dump_to_file` 분석 결과, `JdkClientHttpRequest`의 `OutputStreamPublisher` + `CompletableFuture.get()` 파이프가 가상 스레드 고동시성 콜드 버스트에서 10초 무응답 데드락을 유발.
   - `Phase5ResilientUpstreamClientStrategy`를 직접 `java.net.http.HttpClient.send(BodyPublishers.ofString)` (HTTP/1.1)로 교체해 콜드 150 RPS 실패율 `100% → 0.00%` 해소 및 10분 Soak(**173,724건, 에러율 `0.034%`, GC Pause P99 `47ms`**) 달성.
2. **`-Xmx256m` 극한 SSE 압박 보호 & G1 Old Gen 전용 Bulkhead (`TC-091`, `TC-092`, `TC-094`)**
   - `-Xmx256m`에서 1,500 SSE 급증 시 GC 스래싱으로 무응답되던 문제를 `SseStreamingService`의 동시 연결 상한(`1000`) + **G1 Old Gen (`MemoryPoolMXBean`)** 힙 압박 Load-Shedding(`heap-guard-ratio=0.88`, `503 + Retry-After`)으로 해결. Young Gen 톱니 오탐을 제거하면서도 `-Xmx256m` OOM 크래시 `0`건 · 부하 완화 직후 `10/10 200 OK` 복귀 입증.
3. **SSE 15초 하트비트 vs 토큰 중계 동시 `SseEmitter.send()` 경합 (`TC-052`)**
   - `heartbeatScheduler`와 `relayStream`의 동시 쓰기 경합을 연결별 `ReentrantLock sendLock`으로 직렬화해 Virtual Thread 피닝 없이(JFR `0`건) 안정적 유휴 하트비트 전송 보장.
4. **Resilience4j `OPEN → HALF_OPEN` 스테일 백그라운드 타이머 조기 전이 (`TC-065`)**
   - `automaticTransitionFromOpenToHalfOpenEnabled(true)`의 백그라운드 타이머 잔존으로 `OPEN` 상태 차단 윈도우가 조기 해제되던 문제를 `false`(요청 시점 지연 평가)로 전환해 Primary 호출 `0`건 완전 차단 달성.
5. **대용량(20만 건) 트래픽 중 Online DDL & 1,002계좌 전수 재무 대사 오차 `0 micros` (`TC-086`, `TC-093`, `TC-096~100`)**
   - `usage_logs` 200,000건 적재 상태에서 100 RPS 부하 중 `ADD INDEX ... ALGORITHM=INPLACE, LOCK=NONE` 무중단 수행(`1,131ms`, 에러 `0%`), Redis Fallback 고속 드레인(`1,239건 → 0` in `13.4s`), NDJSON/DLQ 운영 리플레이 및 1,002계좌 전수 대사(`reconcile-balances.ps1`) **오차 `0 micros`** 검증 완료.

---

## 4. 프로젝트 핵심 문서
- **[`SPEC.md`](./SPEC.md)** — 전체 시스템 아키텍처, MySQL DDL, API 규격, Redis Lua/Kafka/SSE 상세 설계 및 ADR
- **[`TASK.md`](./TASK.md)** — Phase 0 ~ Phase 5 티켓 분해 및 Gate 통과 기준
- **[`BENCHMARK.md`](./BENCHMARK.md)** — Phase 1 → Phase 5 누적 정량 벤치마크 리포트 및 ADR 최종 결론
- **[`VERIFICATION_PLAN.md`](./VERIFICATION_PLAN.md)** — Phase 6 100-Case (`TC-001` ~ `TC-100`) 실사용 내구성 검증 설계서
- **[`VERIFICATION_REPORT.md`](./VERIFICATION_REPORT.md)** — 100-Case 1차(Run 1) vs 최종(Final) 전체 검증 결과 및 조치 리포트
- **[`infra/aws/README.md`](./infra/aws/README.md)** — AWS EC2 (`c7i`) + RDS (`db.t4g.medium`) 단기 격리 실측 프로비저닝·Linux 커널 튜닝(`tune-kernel.sh`)·즉시 삭제 스크립트 가이드

---

## 5. 로컬 실행 및 테스트 재현

### 사전 요구사항
- **JDK 25 (LTS)**, **Docker Desktop** (MySQL 8.4, Redis 7.4, Kafka 3.9, Prometheus, Grafana, Toxiproxy, k6 실행용)

### 1) 인프라 기동 및 빌드
```bash
# 인프라 컨테이너 기동 (MySQL, Redis, Kafka, Prometheus, Grafana, Toxiproxy)
docker compose up -d

# 전체 모듈 빌드 및 단위/통합/Tier 1 (70-Case) 테스트 실행
./gradlew clean test --no-daemon

# 실행용 Boot JAR 패키징
./gradlew :gateway-api:bootJar :billing-worker:bootJar :mock-llm:bootJar --no-daemon
```

### 2) 애플리케이션 실행 (Phase 5 + Virtual Threads 기준)
```bash
# 1. Mock LLM (Primary :8090 / Backup :8091)
java -Xms256m -Xmx256m -jar mock-llm/build/libs/mock-llm-0.1.0-SNAPSHOT.jar --server.port=8090
java -Xms256m -Xmx256m -jar mock-llm/build/libs/mock-llm-0.1.0-SNAPSHOT.jar --server.port=8091

# 2. Billing Worker (:8081, JDBC Bulk Insert 모드)
java -Xms384m -Xmx384m -jar billing-worker/build/libs/billing-worker-0.1.0-SNAPSHOT.jar --spring.profiles.active=jdbc-bulk

# 3. Gateway API (:8080, Phase 5 + Java 25 Virtual Threads)
java -Xms512m -Xmx512m -XX:+UseG1GC -jar gateway-api/build/libs/gateway-api-0.1.0-SNAPSHOT.jar --spring.profiles.active=phase5,thread-virtual
```

### 3) 주요 부하 테스트 · 대사 · Tier 2 검증 재현
```powershell
# Phase 1~3 공통 k6 벤치마크 (Warm-up / Steady / Spike)
powershell -ExecutionPolicy Bypass -File .\load-test\scripts\run-benchmark.ps1 -Phase phase3

# Phase 5 라이브 Chaos 3종
powershell -ExecutionPolicy Bypass -File .\load-test\scripts\run-phase5-chaos.ps1

# Phase 6 Tier 2 라이브 검증 (Toxiproxy / Ops·Online DDL / 10m Soak·Compound Faults)
powershell -ExecutionPolicy Bypass -File .\scripts\verification\run-tier2-network-hell.ps1
powershell -ExecutionPolicy Bypass -File .\scripts\verification\run-tier2-ops-deploy.ps1
powershell -ExecutionPolicy Bypass -File .\scripts\verification\run-tier2-compound-soak.ps1

# 전 계좌 1,002개 MySQL ↔ Redis 잔액 정합성 대사 (0 micros 검증)
powershell -ExecutionPolicy Bypass -File .\scripts\reconcile-balances.ps1
```
