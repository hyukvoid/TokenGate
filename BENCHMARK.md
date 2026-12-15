# TokenGate 최종 벤치마크 리포트 (`BENCHMARK.md`)

> **프로젝트 성격:** LLM API 게이트웨이 도메인에서 대용량 트래픽 병목(InnoDB 행 락, 캐시 스탬피드, 동기 쓰기, 장기 SSE 커넥션 스레드/힙, 장애 전파)을 **Phase 1 → Phase 5**로 단계별 재현하고, 정량 지표와 Testcontainers/Chaos 검증으로 최적화 효과를 증명한 백엔드 벤치마크 실험실.
> **고정 스택:** Java 25 (LTS) · Spring Boot 4.2.0 (Spring MVC) · MySQL 8.4 · Redis 7.4 (`volatile-lru`, 512MB) · Apache Kafka 3.9 (KRaft) · Resilience4j 2.3.0 · Prometheus/Grafana · k6

---

## 1. Phase 1 → Phase 5 전 구간 누적 성능 비교 (로컬 고정 리소스 상한)

### 1.1 JSON API 부하 (`02-steady`: 200 VU / 5분, `03-spike`: 50→500→50 VU / 4분)

| 지표 | Phase 1 (Baseline: 동기 RDB + `FOR UPDATE`) | Phase 2 (+ Redis Lua + Prompt Cache + 10s Write-Back) | Phase 3 (+ Kafka 비동기 + JDBC Bulk Insert) | Phase 1 대비 최종 개선 |
| :--- | :---: | :---: | :---: | :---: |
| **Steady TPS (req/s)** | `174.97` | `879.81` (`5.03×`) | **`1,768.05`** | **+910.5% (10.10×)** |
| **Spike TPS (req/s)** | `165.21` | `837.05` (`5.07×`) | **`1,815.17`** | **+998.7% (10.99×)** |
| **Steady P50 / P95 / P99 (ms)** | `1,093.0 / 1,671.0 / 2,118.7` | `199.3 / 316.8 / 460.9` | **`90.2 / 142.3 / 188.6`** | **P99 -91.1%** |
| **Spike P99 (ms)** | `6,834.86` | `1,250.76` | **`386.76`** | **-94.3%** |
| **Spike HTTP 5xx** | `170` (`0.42%`) | `0` (`0.00%`) | **`0` (`0.00%`)** | **5xx 완전 해소** |
| **`gateway-api` HikariCP Active / Pending** | `20 / 179` (포화) | `20 / 164` (단건 INSERT) | **`1 / 0`** (Spike `2 / 0`) | **Pending 100% 제거** |
| **InnoDB Row Lock Waits (5분)** | `10,451` (`3,034,774 ms`) | `669` (`72,528 ms`) | **`0` (`0 ms`)** | **행 락 대기 0건** |
| **MySQL CPU Max (%)** | `85.23%` | `182.47%` (2 vCPU 포화) | **`129.05%`** (Spike `104.3%`) | 2× 쓰기량에도 -53%p |
| **Kafka Peak Lag / Drain Time** | N/A | N/A | **`1,937 msgs / 3.05s`** | 3초 내 Lag 0 해소 |
| **원장 데이터 정합성** | `114,129 == 114,129` | `550,661 == 550,661` | **`1,114,649 == 1,114,649`** | **유실/중복 0건** |

### 1.2 10만 건 DB 적재 비교 (`billing-worker`, 배치 크기 500)
| 적재 모드 | 대상 건수 | 소요 시간 | 처리량 (rows/s) | 속도 배수 |
| :--- | :---: | :---: | :---: | :---: |
| `jpa-saveall` (`GenerationType.IDENTITY`) | `100,000` | `76,944 ms` | `1,299.6 rows/s` | `1.00×` |
| **`jdbc-bulk`** (`rewriteBatchedStatements=true&useServerPrepStmts=false`) | `100,000` | **`6,106 ms`** | **`16,377.3 rows/s`** | **`12.60×`** |

### 1.3 Phase 4 장기 SSE 스트리밍 (동시 1,000 VU, 스트림당 ~10초, `-Xmx512m`)
| 지표 | `thread-platform` (200 Tomcat + 200 Relay) | `thread-virtual` (Java 25 Virtual Threads) | 개선 폭 |
| :--- | :---: | :---: | :---: |
| **TTFT P50 (ms)** | `8,314.83` | **`93.42`** | **-98.9% (89.0× 빠름)** |
| **TTFT P95 / P99 (ms)** | `10,060.3 / 10,236.1` | **`699.6 / 1,503.3`** | **P95 -93.0%** |
| **Live OS Platform Threads Max** | `369`개 | **`135`개** (JFR run `113`개) | **-63.4%** |
| **Active SSE Post-test** | `0` | **`0`** | 누수 0건 |
| **JFR `jdk.VirtualThreadPinned`** | `0` | **SSE 정상 부하 구간 `0`건** | 피닝 0건 증명 |
| **`-Xmx256m` / 2,000 VU 한계** | N/A | `TTFT 46s`, 에러율 `100%` (힙 포화 재현) | 커넥션당 ~250KB 힙 산정 근거 확보 |

---

## 2. Phase 5 Chaos Engineering & 정합성 검증 요약

| 검증 항목 | 핵심 증빙 수치 | 결과 |
| :--- | :--- | :---: |
| **C-1. 업스트림 503 폭주 (CB + Backup 폴백)** | `9,311`건 중 **HTTP 200 `9,311`건 (`0.00%` 에러)**, Backup `5,818`건 폴백, CB `OPEN` `2.02s`, 자동 `CLOSED` 복구 `1.66s` | **PASS** |
| **C-2a. Kafka 25초 중단 (무손실 Fallback)** | `1,702`건 요청 == MySQL `1,702`건 적재 (**유실 0건**), Redis Fallback 드레인 `0.23s`, `max.block.ms=1000` Fail-Fast 보강 | **PASS** |
| **C-2b. Redis 20초 중단 (Fail-Closed)** | 중단 구간 `503` `2,620`건, **미처리 `500` 에러 `0`건**, 재기동 직후 `200 OK` 자동 복구 | **PASS** |
| **C-3. SSE 1,000연결 중 500개 강제 절단** | 종료 후 `active_sse == 0`, 힙 `263.5 → 240.1 MB` 회수, **전 계좌 1,002개 잔액 대사 `0 micros` 오차** | **PASS** |
| **T3-6. `Idempotency-Key` 재시도 멱등성** | 순차 재시도 `X-Idempotency-Replayed: true`, 동시 10스레드 경합 시 1건 `200` + 9건 `409`, 실패 시 락 즉시 해제 | **PASS** |
| **T3-7. Phase 2↔3 전환/롤백 1,002계좌 대사** | Phase 2(300) → Phase 3(300+20재시도) → Phase 2(200) 전 단계 `1,002`계좌 MySQL/Redis 오차 **`0 micros`** | **PASS** |

---

## 3. ADR 최종 결론 (실측 수치 근거)
- **ADR-001 (동기 RDB Baseline 우선 구축):** Phase 1에서 InnoDB Row Lock `10,451`회(`3,034s`), HikariCP Pending `179`, `175 TPS` 상한을 정량 확보함으로써 Phase 2(`5.03×`)와 Phase 3(`10.10×`)의 독립 변인 효과를 증명했다.
- **ADR-002 (JDBC Bulk Insert vs JPA `saveAll()`):** 10만 건 실측에서 `jdbc-bulk`가 `12.60×` 고속(`16,377 rows/s` vs `1,300 rows/s`)임을 확인했고, Phase 3 실부하에서 MySQL CPU를 `182.5% → 129.1%`로 낮추면서 2배의 쓰기량을 Lag `3.05초` 내에 소화했다.
- **ADR-003 (Mock LLM 하이브리드):** 결정론적 지연/토큰/장애 제어(`/mock/admin/faults`)를 통해 111만 건 반복 부하와 Chaos 3종을 GPU 비용 0원으로 재현했다.
- **ADR-004 (Redis Lua 원자 선차감 + 비동기 원장):** 50 동시 스레드 초과 차감 `0`건, 전 계좌 1,002개 전환/롤백/대량 이탈 대사 오차 `0 micros`를 달성했다.
- **ADR-005 (Spring MVC + Java 25 Virtual Threads):** WebFlux 전면 재작성 없이 설정/Executor 전환만으로 1,000 동시 SSE의 TTFT P50을 `8,315ms → 93.4ms`(89×) 단축하고 OS 스레드를 `63.4%` 절감했다.

---

## 4. AWS 단기 격리 실측 체크리스트 (사용자 실행용)
- 프로비저닝/커널 튜닝/삭제 스크립트 준비 완료: [infra/aws/README.md](./infra/aws/README.md)
- AWS 실측 완료 후 아래 표에 튜닝 전/후 수치를 기입하고 `./infra/aws/teardown.sh`로 즉시 삭제한다.

| 측정 환경 | JSON Spike TPS / P99 | SSE 5,000 VU TTFT P95 / Error Rate | 비고 |
| :--- | :---: | :---: | :--- |
| AWS EC2 Default OS (튜닝 전) | *(실측 후 기입)* | *(실측 후 기입)* | `ulimit -n 1024`, `somaxconn 4096` |
| AWS EC2 Tuned OS (`tune-kernel.sh` 후) | *(실측 후 기입)* | *(실측 후 기입)* | `ulimit -n 65535`, `somaxconn 65535` |
