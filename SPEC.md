# TokenGate Technical Specification (`SPEC.md`)

> **문서 성격:** LLM API 게이트웨이 도메인에서 대용량 트래픽 병목(RDB 행 락, 캐시 스탬피드, 동기 I/O, 장기 SSE 커넥션 메모리, 업스트림 장애 전파)을 단계별로 재현하고 정량적 수치로 최적화를 증명하기 위한 벤치마크 실험실 기술 명세서.
> **비목표(Out of Scope):** 프론트엔드 UI, 회원가입/로그인/OAuth, 실제 PG 결제 연동, 실제 상용 LLM API 과금 호출. 모든 API Key는 사전 정의된 DB 시딩 데이터로 대체한다.

---

## 0. 고정 기술 스택 및 실행 환경 제약

### 0.1 소프트웨어 스택 (공식 호환 버전 고정)
| 구분 | 기술 및 버전 | 비고 |
| :--- | :--- | :--- |
| **Language** | Java 25 (LTS) | Virtual Threads, ZGC/G1GC 튜닝 대상 |
| **Framework** | Spring Boot 4.2.x | Spring MVC 기반 유지 (WebFlux 전면 재작성 금지) |
| **Build Tool** | Gradle (Kotlin DSL) 멀티모듈 | Spring Boot 4.2 / Java 25 공식 호환 의존성만 사용 |
| **RDBMS** | MySQL 8.4 (LTS) | InnoDB, `utf8mb4_0900_ai_ci` |
| **Cache / Rate Limit** | Redis 7.x | Lua Script 원자 연산, `allkeys-lru` |
| **Message Broker** | Apache Kafka 3.9+ (KRaft 모드) | ZooKeeper 미사용, 단일 브로커(로컬) |
| **Observability** | Prometheus + Grafana + Micrometer | JVM, HikariCP, Kafka, Redis, Custom Business Metrics |
| **Load Generator** | k6 (Grafana k6) | 스크립트 및 결과 JSON/HTML을 `load-test/`에 보관 |
| **Resilience** | Resilience4j (Spring Boot 4.2 호환 버전) | Circuit Breaker, Bulkhead, TimeLimiter |

### 0.2 재현 가능한 로컬 리소스 상한선 (Docker Compose & JVM)
로컬 벤치마크의 일관성과 의도적 병목(OOM, GC Pause, Connection Pool 고갈, Row Lock 경합)의 신속한 재현을 위해 모든 컨테이너와 JVM 프로세스의 리소스 상한을 아래와 같이 고정한다.

| 대상 프로세스 / 컨테이너 | CPU 제한 | 컨테이너 `mem_limit` | JVM / 엔진 메모리 설정 | 비고 |
| :--- | :---: | :---: | :--- | :--- |
| `gateway-api` | 2.0 vCPU | `1024m` | `-Xms512m -Xmx512m -XX:+UseG1GC -XX:MaxGCPauseMillis=100` | Phase 4 메모리 한계 측정 시 `-Xmx256m` 프로파일 병행 테스트 |
| `billing-worker` | 1.0 vCPU | `768m` | `-Xms384m -Xmx384m -XX:+UseG1GC` | 배치 컨슈머 전용 |
| `mock-llm` (Primary) | 1.0 vCPU | `512m` | `-Xms256m -Xmx256m -XX:+UseG1GC` | Virtual Threads 활성화하여 업스트림 자체가 병목이 되지 않도록 격리 |
| `mock-llm-backup` (Phase 5) | 1.0 vCPU | `512m` | `-Xms256m -Xmx256m -XX:+UseG1GC` | 장애 폴백 전용 보조 인스턴스 |
| `mysql` (8.4) | 2.0 vCPU | `1536m` | `innodb_buffer_pool_size=768M`, `max_connections=300` | Phase 1 락 경합 및 I/O 병목 측정용 고정 |
| `redis` (7) | 1.0 vCPU | `640m` | `--maxmemory 512mb --maxmemory-policy allkeys-lru` | OS 오버헤드 128MB 확보 |
| `kafka` (KRaft) | 1.5 vCPU | `1024m` | `KAFKA_HEAP_OPTS="-Xms512m -Xmx512m"` | 단일 노드 컨트롤러+브로커 겸용 |
| `prometheus` | 0.5 vCPU | `512m` | `--storage.tsdb.retention.time=7d` | Scrape interval `5s` |
| `grafana` | 0.5 vCPU | `384m` | 기본값 | 대시보드 프로비저닝 포함 |

---

## 1. 프로젝트 목표 및 단계별 진화 전략 (Phase 1 ~ Phase 5)

- **코드 공존 및 실행 전략:** 단일 `main` 브랜치에서 **Spring Profile(`phase1` ~ `phase5`) + 전략 패턴**으로 모든 Phase 구현을 공존시켜 언제든 교차 재현할 수 있게 유지하며, 각 Phase 완료 시점마다 Git 태그(`phase-1-baseline` ~ `phase-5-chaos`)도 병행한다.
- 모든 Phase는 동일한 k6 부하 시나리오를 실행해 직전 Phase 대비 정량적 개선 폭을 기록한다.

### Phase 1: Baseline (동기식 RDB / JPA)
- **목표:** 최적화 없는 가장 단순한 동기식 구조로 기준 지표(Baseline)를 확보하고, RDB 행 락 경합과 커넥션 풀 고갈을 수치로 재현한다.
- **동작 구조:**
  1. 요청마다 `api_keys` 테이블에서 `key_hash` 조회.
  2. RPM/TPM 한도 검증을 위해 `usage_logs` 최근 1분 집계 쿼리 실행.
  3. **의도적 행 락 경합 유발:** 동일 API Key에 대해 `SELECT ... FROM api_keys WHERE id = ? FOR UPDATE`로 비관적 락을 획득한 상태에서 잔액(`credit_balance_micros`) 검증 및 차감 수행.
  4. `mock-llm` 동기 HTTP 호출(JSON).
  5. 응답 수신 후 JPA `usageLogRepository.save()`로 건별 동기 INSERT 및 트랜잭션 커밋.
- **예상 병목:** Hot API Key 동시 요청 시 InnoDB Row Lock Wait 급증, 업스트림 대기 시간 동안 DB 커넥션/락 점유로 HikariCP Pending 급증, 단건 INSERT 부하.

### Phase 2: Redis 도입 (정적/동적 분리, Lua 원자 연산, 프롬프트 캐시)
- **목표:** 요청 경로(Hot Path)에서 인증·한도·잔액 검증을 위한 RDB 조회 및 행 락을 제거한다.
- **동작 구조:**
  1. **정적 메타데이터와 동적 잔액 분리:** `api_keys`의 정적 속성(`status`, `rpm_limit`, `tpm_limit`)은 Redis 캐시(`tg:apikey:meta:{key_hash}`)로 분리하고, 동적 잔액(`credit_balance_micros`)은 별도 키(`tg:apikey:credit:{api_key_id}`)에서 원자적으로 관리한다.
  2. **Lua Script 기반 원자적 사전 예약 및 사후 정산:** 단일 Lua 스크립트로 RPM(+1), TPM(+`prompt_tokens + max_tokens`), 예상 비용(`estimated_cost_micros`)을 원자적으로 검증·선차감한다. 응답 완료 시 실제 사용량과의 차액을 사후 정산 Lua 스크립트로 즉시 반환한다.
  3. **프롬프트 캐시:** `temperature == 0`, `stream == false`, 응답 크기 `<= 16KB` 조건을 만족하는 요청에 한해 Redis 응답 캐시 적용.
  4. **MySQL 잔액 동기화 및 로그 저장 경계:** Hot Key 행 락 재발을 막기 위해 Phase 2 요청 경로에서는 MySQL `api_keys.credit_balance_micros` 동기 UPDATE를 생략하고, **10초 주기 배치 잡**으로만 누적 차감액을 MySQL에 반영한다(Phase 3부터 `billing-worker`로 이관). `usage_logs` INSERT는 Phase 3 비동기 분리 효과의 순수 측정을 위해 Phase 2까지 동기 INSERT를 유지한다.
- **검증 목표:** Hot Key 락 대기 `0ms`, 인증/한도 체크 P99 `< 5ms`, 캐시 히트 경로 P99 `< 15ms`.

### Phase 3: Kafka 비동기 분리 및 JDBC Bulk Insert
- **목표:** 과금·로그 영속화를 요청 응답 경로에서 완전히 분리하고, JPA 단건/배치 저장 대비 JDBC Bulk Insert의 처리량 차이를 증명한다.
- **동작 구조:**
  1. `gateway-api`는 응답 반환 직전(또는 SSE 완료 시점) `llm.usage.events` 토픽으로 사용량 이벤트를 비동기 발행한다.
  2. Kafka 발행 실패 시 Redis Fallback List(`tg:fallback:usage_events`) 및 로컬 링버퍼로 유실을 방어한다.
  3. `billing-worker`가 배치 컨슈머(`max.poll.records=500`)로 이벤트를 소비해 `usage_logs`에 **JDBC Bulk Insert**(`rewriteBatchedStatements=true`, `INSERT IGNORE`)를 수행하고, 신규 삽입된 건에 대해서만 `api_keys.credit_balance_micros`를 배치 집계 반영한다.
  4. 벤치마크 비교용으로 `billing-worker`에 `jpa-saveall` vs `jdbc-bulk` 프로파일을 제공해 동일 10만 건 이벤트 적재 속도와 MySQL CPU를 비교한다.
- **검증 목표:** `gateway-api`의 DB 커넥션 사용량 95% 이상 감소, Consumer Lag 0 유지, `jdbc-bulk` 대비 `jpa-saveall` 처리량(rows/sec) 정량 비교.

### Phase 4: SSE 스트리밍 및 스레드/메모리 튜닝
- **목표:** `stream: true` SSE 응답을 지원하면서, Spring MVC를 유지한 채 **Platform Thread Pool(Tomcat 기본)** vs **Java 25 Virtual Threads**의 동시 장기 연결 처리 한계와 힙 메모리 사용량을 비교한다.
- **동작 구조:**
  1. `gateway-api`는 Spring MVC(`SseEmitter`) 기반으로 `mock-llm`의 SSE 스트림을 청크 단위로 중계한다.
  2. 동일 하드웨어 제약(`-Xmx512m`, 추가 스트레스 `-Xmx256m`)에서 프로파일 전환만으로 두 스레드 모델을 대조한다:
     - `thread-platform`: Tomcat 기본 플랫폼 스레드 (`server.tomcat.threads.max=200`)
     - `thread-virtual`: Java 25 Virtual Threads (`spring.threads.virtual.enabled=true`)
  3. 클라이언트 강제 이탈(Broken Pipe / Reset) 감지 시 업스트림 HTTP 스트림 즉시 취소, 현재까지 전송된 토큰 기준 사후 정산, `SseEmitter` 리소스 회수를 검증한다.
- **검증 목표:** 동시 3,000~5,000 SSE 커넥션에서 Platform Thread의 큐 적체/타임아웃 재현 및 Virtual Threads 전환 시 스레드당 메모리/처리량 개선 수치 확보.

### Phase 5: Chaos Engineering 및 AWS 격리 실측 벤치마크
- **목표:** 업스트림/인프라 장애 시 게이트웨이의 생존성(장애 격리)을 증명하고, 로컬 단일 호스트의 자원 경합을 배제한 AWS 격리 환경에서 최종 한계 성능을 측정한다.
- **동작 구조:**
  1. **Resilience4j Circuit Breaker + Fallback:** Primary `mock-llm`에서 429/503 폭주 시 서킷 오픈 후 `mock-llm-backup`으로 자동 우회.
  2. **Chaos 3종 자동 검증:** 업스트림 429/503 폭주, Redis/Kafka 일시 중단, 스트리밍 중 클라이언트 대량 이탈.
  3. **AWS 단기 실측 환경 (서버/부하생성기 물리 분리, 수동/셸 스크립트 프로비저닝 후 즉시 삭제):**
     - `EC2-App` (`c7i.xlarge` 4vCPU/8GB): `gateway-api`, `billing-worker`, `redis`, `kafka`
     - `EC2-Mock` (`c7i.large` 2vCPU/4GB): `mock-llm`, `mock-llm-backup`
     - `EC2-LoadGen` (`c7i.xlarge` 4vCPU/8GB): `k6` 전용 (부하 생성기 CPU 포화 방지)
     - `AWS RDS MySQL 8.4` (`db.t4g.medium`, Single-AZ; 벤치마크 완료 직후 즉시 삭제)
  4. **Linux 커널 튜닝 체크리스트 (Before/After 비교):**
     - `ulimit -n 65535` (파일 디스크립터 상한; 대량 SSE 소켓 확보)
     - `net.core.somaxconn = 65535` (TCP Listen 백로그 큐 확장)
     - `net.ipv4.tcp_max_syn_backlog = 65535` (SYN 큐 오버플로우 방지)
     - `net.ipv4.ip_local_port_range = 1024 65535` (게이트웨이→업스트림 Ephemeral Port 고갈 방지)
     - `net.ipv4.tcp_tw_reuse = 1` (TIME_WAIT 소켓 재사용)
     - `net.core.netdev_max_backlog = 16384` (NIC 수신 큐 버퍼)

---

## 2. 멀티모듈 구조 및 책임 분리

Gradle 루트 프로젝트 `tokengate` 아래 정확히 4개 모듈로 구성한다. (불필요한 공통 모듈 과설계를 피하고, `gateway-api`와 `billing-worker` 간 Kafka 이벤트 스키마는 JSON 계약으로 느슨하게 결합한다.)

| 모듈명 | 역할 및 책임 | 포트 | 인바운드 프로토콜 | 아웃바운드 프로토콜 / 대상 |
| :--- | :--- | :---: | :--- | :--- |
| `gateway-api` | 클라이언트 인증, RPM/TPM/잔액 사전 예약 및 정산, 프롬프트 캐시, 업스트림 프록시(JSON/SSE), Circuit Breaker, 사용량 이벤트 발행, 사용량 조회 API | `8080` | HTTP/1.1 (JSON, SSE) | HTTP/1.1 & SSE → `mock-llm` (`8090`, `8091`)<br>RESP → `redis` (`6379`)<br>Kafka Producer → `kafka` (`9092`)<br>JDBC → `mysql` (`3306`) |
| `billing-worker` | `llm.usage.events` 배치 소비, `usage_logs` JDBC Bulk Insert(멱등성 보장), `api_keys` 잔액 배치 동기화, 실패 이벤트 재시도 및 DLQ/`failed_events` 적재 | `8081` (Actuator/Metrics 전용) | Kafka Consumer (`llm.usage.events`, `llm.usage.dlq`) | JDBC → `mysql` (`3306`)<br>Kafka Producer → `llm.usage.dlq` (`9092`) |
| `mock-llm` | 결정론적 LLM 응답 생성기. 지연(TTFT), 토큰 방출 간격, 실패율(429/503), 중도 스트림 끊김을 파라미터 및 런타임 제어 API로 시뮬레이션 | `8090` (Primary)<br>`8091` (Backup) | HTTP/1.1 (JSON, SSE) | 없음 (Stateless) |
| `load-test` | k6 부하 시나리오 스크립트(`warmup`, `steady`, `spike`, `sse`, `chaos`), Phase별 측정 결과(JSON/CSV/리포트) 아카이빙 | N/A | N/A | HTTP/1.1 & SSE → `gateway-api` (`8080`)<br>HTTP → `mock-llm` Admin API (`8090`) |

### 전체 요청 흐름 (Phase 3~5 기준)
```text
[k6 / Client]
     │  POST /v1/chat/completions (JSON or SSE)
     ▼
[gateway-api :8080] ──(1) Auth Meta / Prompt Cache / Lua Reserve & Settle──▶ [Redis :6379]
     │                                                                            ▲
     ├──(2) Proxy + Circuit Breaker──▶ [mock-llm :8090] (Fallback: :8091)         │ (Kafka 장애 시 Fallback List)
     │                                                                            │
     └──(3) Async UsageEvent─────────▶ [Kafka :9092 (llm.usage.events)] ──────────┘
                                              │
                                              ▼ (Batch Poll: 500 records)
                                    [billing-worker :8081]
                                      ├── JDBC Bulk Insert (INSERT IGNORE) ──▶ [MySQL :3306 (usage_logs, api_keys)]
                                      └── Exhausted Retries ─────────────────▶ [Kafka (llm.usage.dlq)] ──▶ [MySQL (failed_events)]
```

---

## 3. MySQL 데이터베이스 스키마 (DDL)

### 3.1 정수 기반 금액 및 토큰 정산 규약
부동소수점(`FLOAT`, `DOUBLE`) 오차 및 `DECIMAL` 연산 오버헤드를 제거하기 위해 모든 금액과 잔액은 **1/1,000,000 USD 단위 정수(`micros`, `BIGINT`)**로 저장하고 정수 연산만 사용한다.

- **단위 정의:** `1 USD = 1,000,000 micros` (`1,000 micros = $0.001`).
- **오버플로우 안전 범위:** signed `BIGINT` 최대값 `9,223,372,036,854,775,807` ≈ `$9.22 × 10^12`.
- **단가 테이블 (하드코딩된 모델 가격표, 단위: `micros per 1,000,000 tokens`):**

| 모델명 | Input 단가 (`micros / 1M tokens`) | Output 단가 (`micros / 1M tokens`) | 비고 |
| :--- | :---: | :---: | :--- |
| `gpt-4o-mini-mock` | `150,000` ($0.15 / 1M) | `600,000` ($0.60 / 1M) | 기본 벤치마크 모델 |
| `gpt-4o-mock` | `2,500,000` ($2.50 / 1M) | `10,000,000` ($10.00 / 1M) | 고비용 잔액 소진 테스트용 |

- **비용 계산 공식 (정수 올림 나눗셈, 0원 누락 방지):**
  ```text
  input_cost_micros  = (prompt_tokens     * input_price_per_1m_micros  + 999_999) / 1_000_000
  output_cost_micros = (completion_tokens * output_price_per_1m_micros + 999_999) / 1_000_000
  total_cost_micros  = input_cost_micros + output_cost_micros
  ```
- **사전 예약 비용 공식:** `reserved_cost_micros = input_cost_micros + ((max_tokens * output_price_per_1m_micros + 999_999) / 1_000_000)`.
- **입력 토큰(`prompt_tokens`) 산정 공식 (결정론적 휴리스틱):** 외부 토크나이저 의존성과 BPE 연산 편차를 배제하고 O(N) 결정론적 벤치마크 재현성을 확보하기 위해 아래 정수 공식을 사용한다.
  ```text
  total_chars   = sum(message.role.length() + message.content.length() for message in messages)
  prompt_tokens = ((total_chars + 3) / 4) + (messages.size() * 4) + 3
  ```

### 3.2 DDL (`MySQL 8.4`, `InnoDB`)

```sql
CREATE DATABASE IF NOT EXISTS tokengate
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_0900_ai_ci;

USE tokengate;

-- 1. API Key 마스터 및 잔액 테이블
CREATE TABLE api_keys (
    id                    BIGINT          NOT NULL AUTO_INCREMENT,
    key_hash              CHAR(64)        NOT NULL COMMENT 'SHA-256 hex of raw API key',
    key_prefix            VARCHAR(16)     NOT NULL COMMENT '디버깅/식별용 접두사 (예: tg_live_0001)',
    name                  VARCHAR(100)    NOT NULL,
    status                VARCHAR(20)     NOT NULL DEFAULT 'ACTIVE' COMMENT 'ACTIVE | SUSPENDED | REVOKED',
    rpm_limit             INT             NOT NULL COMMENT '분당 최대 요청 수',
    tpm_limit             INT             NOT NULL COMMENT '분당 최대 토큰 수 (prompt + completion)',
    credit_balance_micros BIGINT          NOT NULL DEFAULT 0 COMMENT '현재 잔액 (1 USD = 1,000,000 micros)',
    created_at            DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at            DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_api_keys_key_hash (key_hash),
    KEY idx_api_keys_status (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- 2. LLM 사용량 및 과금 원장 테이블
CREATE TABLE usage_logs (
    id                 BIGINT          NOT NULL AUTO_INCREMENT,
    request_id         VARCHAR(64)     NOT NULL COMMENT '게이트웨이 발급 UUIDv7 또는 클라이언트 X-Request-Id (멱등성 키)',
    api_key_id         BIGINT          NOT NULL,
    model              VARCHAR(64)     NOT NULL,
    status             VARCHAR(20)     NOT NULL COMMENT 'COMPLETED | CANCELLED | FAILED | CACHE_HIT',
    prompt_tokens      INT             NOT NULL DEFAULT 0,
    completion_tokens  INT             NOT NULL DEFAULT 0,
    total_tokens       INT             NOT NULL DEFAULT 0,
    cost_micros        BIGINT          NOT NULL DEFAULT 0,
    latency_ms         INT             NOT NULL DEFAULT 0 COMMENT '게이트웨이 전체 처리 시간(ms)',
    is_stream          TINYINT(1)      NOT NULL DEFAULT 0 COMMENT '0=JSON, 1=SSE',
    upstream_node      VARCHAR(32)     NOT NULL DEFAULT 'primary' COMMENT 'primary | backup | cache',
    created_at         DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_usage_logs_request_id (request_id),
    KEY idx_usage_logs_apikey_created (api_key_id, created_at),
    KEY idx_usage_logs_apikey_model_created (api_key_id, model, created_at),
    CONSTRAINT fk_usage_logs_api_key FOREIGN KEY (api_key_id) REFERENCES api_keys (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- 3. Kafka DLQ 실패 이벤트 영속화 테이블
CREATE TABLE failed_events (
    id                 BIGINT          NOT NULL AUTO_INCREMENT,
    event_id           VARCHAR(64)     NOT NULL COMMENT 'DLQ 적재 고유 식별자(UUID)',
    topic              VARCHAR(128)    NOT NULL COMMENT '원본 토픽명 (llm.usage.events)',
    partition_no       INT             NOT NULL,
    offset_no          BIGINT          NOT NULL,
    api_key_id         BIGINT          NULL,
    request_id         VARCHAR(64)     NULL,
    payload            JSON            NOT NULL COMMENT '원본 이벤트 JSON 본문',
    error_type         VARCHAR(128)    NOT NULL COMMENT '예외 클래스명 또는 분류 코드',
    error_message      TEXT            NOT NULL,
    retry_count        INT             NOT NULL DEFAULT 0,
    status             VARCHAR(20)     NOT NULL DEFAULT 'PENDING' COMMENT 'PENDING | REPLAYED | DISCARDED',
    created_at         DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    resolved_at        DATETIME(3)     NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_failed_events_event_id (event_id),
    KEY idx_failed_events_status_created (status, created_at),
    KEY idx_failed_events_request_id (request_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

### 3.3 인덱스 설계 의도
- `api_keys.uk_api_keys_key_hash`: 인증 시 `WHERE key_hash = ?` O(log N) 단건 탐색 보장. 원문 키는 DB에 저장하지 않는다.
- `usage_logs.uk_usage_logs_request_id`: Kafka At-least-once 환경에서 재전송된 동일 `request_id`에 대해 `INSERT IGNORE`로 중복 과금을 DB 레벨에서 원천 차단한다.
- `usage_logs.idx_usage_logs_apikey_created (api_key_id, created_at)`:
  - Phase 1의 최근 1분 RPM/TPM 집계(`WHERE api_key_id = ? AND created_at >= ?`) 범위 스캔.
  - `GET /v1/usage/summary`의 기간별 사용량 조회 시 Filesort 없이 인덱스 범위 스캔 수행.
- `usage_logs.idx_usage_logs_apikey_model_created (api_key_id, model, created_at)`: 모델 필터가 포함된 `GET /v1/usage/summary?model=...` 쿼리 최적화.
- `failed_events.idx_failed_events_status_created (status, created_at)`: 운영 재처리 배치가 `WHERE status = 'PENDING' ORDER BY created_at ASC LIMIT 100`으로 미처리 DLQ 건만 빠르게 조회.

### 3.4 DB 마이그레이션 및 시딩 데이터 규약
- **실행 주체:** `gateway-api`가 기동 시 **Flyway**로 `V1__init_schema.sql` 및 `V2__seed_api_keys.sql`을 자동 실행한다. `billing-worker`는 스키마 충돌 방지를 위해 `spring.flyway.enabled=false`로 고정한다.
- **시딩 데이터 (`V2__seed_api_keys.sql`, 총 1,004개 키):**
- **Hot Key 2개 (`tg_bench_hot_01`, `tg_bench_hot_02`):** `rpm_limit = 100,000`, `tpm_limit = 100,000,000`, `credit_balance_micros = 10,000,000,000` ($10,000). Phase 1 행 락 경합 집중 테스트용.
- **일반 분산 Key 1,000개 (`tg_bench_user_0001` ~ `tg_bench_user_1000`):** `rpm_limit = 6,000`, `tpm_limit = 5,000,000`, `credit_balance_micros = 1,000,000,000` ($1,000).
- **한도/잔액 고갈 검증 Key 2개 (`tg_bench_low_quota`, `tg_bench_zero_credit`):** 각각 `rpm_limit = 5` 및 `credit_balance_micros = 0`으로 `429`/`402` 자동 검증용.

---

## 4. API 명세 (OpenAI 호환 단순화 규격)

### 4.1 `POST /v1/chat/completions` (`gateway-api`)

#### 요청 헤더
- `Authorization: Bearer <raw_api_key>` (필수)
- `Content-Type: application/json` (필수)
- `X-Request-Id: <uuid>` (선택; 미전달 시 게이트웨이가 UUIDv7 생성)

#### 요청 바디 (JSON)
```json
{
  "model": "gpt-4o-mini-mock",
  "messages": [
    { "role": "system", "content": "You are a concise assistant." },
    { "role": "user", "content": "Explain InnoDB row locking in 3 sentences." }
  ],
  "max_tokens": 128,
  "temperature": 0.0,
  "stream": false,
  "mock_options": {
    "delay_ms": 50,
    "token_interval_ms": 20,
    "fail_rate": 0.0
  }
}
```
- `max_tokens`: 필수 또는 생략 시 기본값 `256` (최대 `4096`). TPM 사전 예약량 계산에 사용.
- `temperature`: 기본값 `1.0`. **`0` 또는 `0.0`일 때만** 프롬프트 캐시 대상.
- `mock_options`: 선택 필드. 벤치마크 스크립트에서 요청별 지연/장애를 제어할 때 `mock-llm`으로 그대로 전달한다.

#### 응답 — JSON 모드 (`stream: false`, `200 OK`)
- **응답 헤더:** `X-Request-Id`, `X-Cache-Status: HIT | MISS | BYPASS`, `X-Upstream-Node: primary | backup | cache`
```json
{
  "id": "chatcmpl-01945f2c-8a7b-7000-8000-000000000001",
  "object": "chat.completion",
  "created": 1765770000,
  "model": "gpt-4o-mini-mock",
  "choices": [
    {
      "index": 0,
      "message": {
        "role": "assistant",
        "content": "InnoDB uses record locks on index entries..."
      },
      "finish_reason": "stop"
    }
  ],
  "usage": {
    "prompt_tokens": 24,
    "completion_tokens": 64,
    "total_tokens": 88
  }
}
```

#### 응답 — SSE 모드 (`stream: true`, `200 OK`)
- **응답 헤더:**
  - `Content-Type: text/event-stream; charset=UTF-8`
  - `Cache-Control: no-cache`
  - `Connection: keep-alive`
  - `X-Accel-Buffering: no`
  - `X-Request-Id`, `X-Upstream-Node`
- **청크 포맷:**
```text
data: {"id":"chatcmpl-01945f2c","object":"chat.completion.chunk","created":1765770000,"model":"gpt-4o-mini-mock","choices":[{"index":0,"delta":{"role":"assistant","content":"InnoDB "},"finish_reason":null}]}

: keep-alive

data: {"id":"chatcmpl-01945f2c","object":"chat.completion.chunk","created":1765770000,"model":"gpt-4o-mini-mock","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":24,"completion_tokens":64,"total_tokens":88}}

data: [DONE]

```

#### 공통 에러 응답 포맷 및 HTTP 상태 코드 규약
```json
{
  "error": {
    "code": "RATE_LIMIT_EXCEEDED",
    "type": "rate_limit_error",
    "message": "TPM limit exceeded for api_key_id=101",
    "request_id": "01945f2c-8a7b-7000-8000-000000000001"
  }
}
```

| HTTP Status | `error.code` | 발생 조건 | 추가 응답 헤더 / 처리 |
| :---: | :--- | :--- | :--- |
| `400` | `INVALID_REQUEST` | 필수 필드 누락, `max_tokens > 4096`, 미지원 모델명 | 없음 |
| `401` | `INVALID_API_KEY` | `Authorization` 헤더 누락, 존재하지 않는 키, `status != ACTIVE` | 없음 |
| `402` | `INSUFFICIENT_CREDIT` | `credit_balance_micros < reserved_cost_micros` | 없음 |
| `429` | `RATE_LIMIT_EXCEEDED` | RPM 또는 TPM 한도 초과 | `Retry-After: <seconds_until_next_minute>` |
| `502` | `UPSTREAM_BAD_GATEWAY` | `mock-llm` 비정상 응답(파싱 불가, 예기치 않은 5xx) | 예약 토큰/잔액 전액 환불 |
| `503` | `SERVICE_UNAVAILABLE` | Circuit Breaker OPEN & 백업 업스트림 불가, 또는 Redis 장애 시 Fail-Closed 발동 | `Retry-After: 5` |
| `504` | `UPSTREAM_TIMEOUT` | 업스트림 연결(2s) 또는 응답(15s) 타임아웃 초과 | 예약 토큰/잔액 전액 환불 |

---

### 4.2 `GET /v1/usage/summary` (`gateway-api`)
- **인증:** `Authorization: Bearer <raw_api_key>` (해당 키 본인의 사용량만 조회)
- **쿼리 파라미터:**
  - `from` (필수, ISO-8601 UTC, 예: `2026-12-15T00:00:00Z`)
  - `to` (필수, ISO-8601 UTC, 최대 조회 범위 31일)
  - `model` (선택, 특정 모델 필터)
- **응답 (`200 OK`):**
```json
{
  "api_key_id": 101,
  "period": {
    "from": "2026-12-15T00:00:00Z",
    "to": "2026-12-15T23:59:59Z"
  },
  "total_requests": 15240,
  "cache_hit_requests": 3120,
  "cancelled_requests": 42,
  "prompt_tokens": 412000,
  "completion_tokens": 1205000,
  "total_tokens": 1617000,
  "total_cost_micros": 784800,
  "remaining_credit_micros": 999215200,
  "by_model": [
    {
      "model": "gpt-4o-mini-mock",
      "requests": 15240,
      "total_tokens": 1617000,
      "cost_micros": 784800
    }
  ]
}
```
- **참고:** `remaining_credit_micros`는 Phase 1에서는 MySQL `api_keys.credit_balance_micros`를, Phase 2~5에서는 Redis 실시간 잔액 키(미스 시 MySQL)를 반환한다.

---

### 4.3 `POST /mock/completions` & 장애 제어 API (`mock-llm`)

#### 요청 바디 (`POST /mock/completions`)
```json
{
  "request_id": "01945f2c-8a7b-7000-8000-000000000001",
  "model": "gpt-4o-mini-mock",
  "prompt_tokens": 24,
  "max_tokens": 128,
  "stream": true,
  "delay_ms": 50,
  "jitter_ms": 10,
  "token_interval_ms": 20,
  "fail_rate": 0.0,
  "fail_status": 503,
  "drop_after_tokens": -1
}
```

| 파라미터 | 타입 | 기본값 | 설명 |
| :--- | :---: | :---: | :--- |
| `delay_ms` | int | `30` | 최초 응답(TTFT) 전 인공 지연 시간(ms) |
| `jitter_ms` | int | `0` | `delay_ms`에 추가할 균일 분포 난수 범위 `[0, jitter_ms]` |
| `token_interval_ms` | int | `15` | `stream: true` 시 토큰 청크 간 방출 간격(ms) |
| `max_tokens` | int | `64` | 생성할 결정론적 출력 토큰 수 (최대 4096) |
| `fail_rate` | double | `0.0` | `0.0 ~ 1.0` 확률로 에러 응답 반환 |
| `fail_status` | int | `503` | `fail_rate` 트리거 시 반환할 HTTP 상태 코드 (`429` 또는 `503`) |
| `drop_after_tokens` | int | `-1` | `> 0` 설정 시 해당 토큰 수 방출 후 소켓 강제 종료 (중도 장애 시뮬레이션) |

#### 런타임 전역 장애 주입 API (`POST /mock/admin/faults`)
Chaos 테스트 중 컨테이너 재시작 없이 특정 `mock-llm` 인스턴스의 전역 장애를 주입/해제한다.
```json
{
  "override_enabled": true,
  "fail_rate": 0.8,
  "fail_status": 503,
  "delay_ms": 200
}
```

---

## 5. 핵심 최적화 및 정합성 상세 설계

### 5.1 Redis 설계 (Phase 2~5)

#### 키 네이밍 규약 및 TTL
| 용도 | 키 패턴 | 자료형 | TTL | 비고 |
| :--- | :--- | :---: | :---: | :--- |
| 정적 API Key 메타 | `tg:apikey:meta:{key_hash}` | String (JSON) | `300s + jitter(0~30s)` | `id, status, rpm_limit, tpm_limit` 저장. 미존재 키는 `"__NULL__"` 값으로 `30s` 네거티브 캐싱 |
| 동적 잔액 (micros) | `tg:apikey:credit:{api_key_id}` | String (Int64) | `3600s` | 미스 시 DB에서 로드(`SET NX`), Lua로 원자 차감/환불 |
| 분당 RPM 카운터 | `tg:rl:rpm:{api_key_id}:{epoch_min}` | String (Int64) | `120s` | `epoch_min = floor(epoch_sec / 60)` |
| 분당 TPM 카운터 | `tg:rl:tpm:{api_key_id}:{epoch_min}` | String (Int64) | `120s` | 사전 예약 시 증가, 사후 정산 시 미사용분 차감 |
| 정산 멱등성 마커 | `tg:settled:{request_id}` | String (`"1"`) | `300s` | 동일 요청에 대한 중복 환불 방지 |
| 프롬프트 응답 캐시 | `tg:cache:prompt:{sha256_hash}` | String (JSON) | `600s` | 해시 입력: `model + canonical_messages + max_tokens` |
| 캐시 스탬피드 락 | `tg:lock:hydrate:{entity}:{id}` | String (token) | `3s` (`PX 3000`) | 메타/잔액 DB 하이드레이션 단발 락 |
| Kafka 실패 Fallback | `tg:fallback:usage_events` | List (JSON) | 없음 (상한 100k) | Kafka 발행 실패 이벤트 임시 적재 |

#### 프롬프트 캐시 조건, 실행 순서 및 메모리 정책
- **캐시 적용 조건 (모두 충족 시):**
  1. `temperature == 0` (또는 `0.0`)
  2. `stream == false`
  3. 직렬화된 JSON 응답 크기 `<= 16,384 bytes (16 KB)`
- **요청 실행 순서 및 HIT 시 한도·과금 정책:**
  1. API Key 인증(`tg:apikey:meta:{key_hash}`) 통과 후, 캐시 대상 요청이면 `reserve_quota_and_credit.lua` 호출 전에 `tg:cache:prompt:{sha256_hash}`를 먼저 조회한다.
  2. **Cache HIT:** RPM 카운터만 `+1` 원자 검증·증가(DoS 방어)하며, **TPM 소모량 `0`, 과금 `cost_micros = 0`**으로 캐시 응답을 즉시 반환한다(`X-Cache-Status: HIT`). 사용량 원장에는 `status = 'CACHE_HIT'`, `cost_micros = 0`으로 기록한다.
  3. **Cache MISS:** `reserve_quota_and_credit.lua` 실행(RPM/TPM/잔액 예약) → 업스트림 호출 → 응답 크기 `<= 16KB`이면 캐시 저장(`EX 600`) 후 사후 정산.
- **메모리 축출 정책:** `maxmemory 512mb`, `maxmemory-policy allkeys-lru`.
  - 프롬프트 캐시 항목 크기를 16KB 이하로 강제해 단일 대용량 응답이 LRU 메모리 풀을 독점하는 것을 방지한다.
  - `allkeys-lru` 하에서 드물게 사용되지 않는 `tg:apikey:credit:{id}`가 축출되더라도 다음 요청 시 DB에서 안전하게 재하이드레이션(`SET NX`)되며, `tg:rl:*` 키는 TTL이 120s로 짧고 활성 트래픽에 의해 지속 접근되므로 축출 우선순위에서 밀린다.

#### Cache Stampede 방지 전략
- `tg:apikey:meta:{key_hash}` 또는 `tg:apikey:credit:{api_key_id}` 캐시 미스 시:
  1. `SET tg:lock:hydrate:... <uuid> NX PX 3000` 획득 시도.
  2. 락 획득 스레드 1개만 MySQL 조회 후 Redis 적재(`SET ... EX`) 및 락 해제(Lua 비교 후 `DEL`).
  3. 락 미획득 스레드는 `50ms` 대기 후 Redis 재조회(최대 3회). 3회 실패 시에만 DB 폴백(Bulkhead 동시성 제한 20).
- 만료 시점 동시 몰림 방지를 위해 메타 캐시 TTL에 `0~30s` 랜덤 지터를 부여한다.

#### Lua Script 의사코드 — 사전 예약 (`reserve_quota_and_credit.lua`)
- **원자성 보장 범위:** RPM 검증+증가, TPM 검증+예약, 잔액 검증+선차감이 단일 Redis 이벤트 루프 틱 내에서 원자적으로 실행된다. 어느 하나라도 실패하면 아무 상태도 변경하지 않고 즉시 실패 코드를 반환한다.
```lua
-- KEYS[1]: tg:rl:rpm:{api_key_id}:{epoch_min}
-- KEYS[2]: tg:rl:tpm:{api_key_id}:{epoch_min}
-- KEYS[3]: tg:apikey:credit:{api_key_id}
-- ARGV[1]: rpm_limit
-- ARGV[2]: tpm_limit
-- ARGV[3]: reserved_tokens (prompt_tokens + max_tokens)
-- ARGV[4]: reserved_cost_micros
-- ARGV[5]: rl_ttl_sec (120)

local credit = redis.call('GET', KEYS[3])
if not credit then
  return { -1, 0, 0, 0 } -- CREDIT_CACHE_MISS: 앱에서 DB 하이드레이션 후 재시도
end
credit = tonumber(credit)

local cur_rpm = tonumber(redis.call('GET', KEYS[1]) or '0')
local cur_tpm = tonumber(redis.call('GET', KEYS[2]) or '0')
local rpm_limit = tonumber(ARGV[1])
local tpm_limit = tonumber(ARGV[2])
local res_tokens = tonumber(ARGV[3])
local res_cost = tonumber(ARGV[4])

if cur_rpm + 1 > rpm_limit then
  return { 4291, cur_rpm, cur_tpm, credit } -- RPM_EXCEEDED
end
if cur_tpm + res_tokens > tpm_limit then
  return { 4292, cur_rpm, cur_tpm, credit } -- TPM_EXCEEDED
end
if credit < res_cost then
  return { 4020, cur_rpm, cur_tpm, credit } -- INSUFFICIENT_CREDIT
end

-- 모두 통과 시 일괄 반영
local new_rpm = redis.call('INCRBY', KEYS[1], 1)
if new_rpm == 1 then redis.call('EXPIRE', KEYS[1], tonumber(ARGV[5])) end

local new_tpm = redis.call('INCRBY', KEYS[2], res_tokens)
if new_tpm == res_tokens then redis.call('EXPIRE', KEYS[2], tonumber(ARGV[5])) end

local new_credit = redis.call('DECRBY', KEYS[3], res_cost)
return { 2000, new_rpm, new_tpm, new_credit } -- OK
```

#### Lua Script 의사코드 — 사후 정산 (`settle_quota_and_credit.lua`)
- **호출 시점:** 업스트림 응답 완료, SSE 중도 취소, 업스트림 에러/타임아웃(`actual_tokens = 0`, `actual_cost_micros = 0`).
- **원자성 & 멱등성 보장:** `KEYS[4]`(`tg:settled:{request_id}`)를 `SET NX EX 300`으로 선점하여 네트워크 재시도나 중복 콜백으로 인한 이중 환불을 차단한다.
```lua
-- KEYS[1]: tg:rl:tpm:{api_key_id}:{reserved_epoch_min}
-- KEYS[2]: tg:apikey:credit:{api_key_id}
-- KEYS[3]: tg:settled:{request_id}
-- ARGV[1]: refund_tokens (max(0, reserved_tokens - actual_tokens))
-- ARGV[2]: refund_cost_micros (reserved_cost_micros - actual_cost_micros; 실패 시 전액)
-- ARGV[3]: settled_ttl_sec (300)

local acquired = redis.call('SET', KEYS[3], '1', 'NX', 'EX', tonumber(ARGV[3]))
if not acquired then
  return { 0, 0 } -- ALREADY_SETTLED (멱등 무시)
end

local refund_tokens = tonumber(ARGV[1])
local refund_cost = tonumber(ARGV[2])

-- TPM 차액 반환 (키가 아직 살아있고 0 미만으로 내려가지 않도록 클램핑)
if refund_tokens > 0 and redis.call('EXISTS', KEYS[1]) == 1 then
  local cur_tpm = tonumber(redis.call('GET', KEYS[1]) or '0')
  local dec = math.min(cur_tpm, refund_tokens)
  if dec > 0 then
    redis.call('DECRBY', KEYS[1], dec)
  end
end

-- 잔액 차액 반환 (키가 존재할 때만 반영; 미스 상태면 다음 DB 하이드레이션이 최종 원장 반영)
local new_credit = -1
if refund_cost ~= 0 and redis.call('EXISTS', KEYS[2]) == 1 then
  new_credit = redis.call('INCRBY', KEYS[2], refund_cost)
end

return { 1, new_credit } -- SETTLED
```

#### Redis 장애 정책 (Fail-Open vs Fail-Closed)
Redis 연결 실패 또는 타임아웃(`500ms`) 발생 시 기능별로 상이한 장애 정책을 적용한다.

| 기능 | 기본 정책 | 동작 |
| :--- | :---: | :--- |
| 프롬프트 캐시 | **Fail-Open** | 캐시 조회/저장 건너뛰고 즉시 업스트림 호출 (`X-Cache-Status: BYPASS`) |
| API Key 정적 메타 | **DB Fallback (Bulkhead 20)** | 동시 20건 제한 하에 MySQL 직접 조회; 초과 시 `503` |
| RPM/TPM & 잔액 예약 | **Fail-Closed (`503`)** | 무제한 과금 유출 방지를 위해 즉시 `503 SERVICE_UNAVAILABLE` 반환. 벤치마크 설정 `tokengate.redis.rate-limit-fail-policy=FAIL_CLOSED \| FAIL_OPEN`으로 실험 시 전환 가능 |

---

### 5.2 Kafka 설계 (Phase 3~5)

#### 토픽 스펙
| 토픽명 | 파티션 수 (로컬 / AWS) | Replication Factor | Retention | 압축 | 파티션 키 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `llm.usage.events` | `6` / `12` | `1` | `7일 (604800000ms)` | `lz4` | `String.valueOf(api_key_id)` |
| `llm.usage.dlq` | `3` / `3` | `1` | `30일 (2592000000ms)` | `lz4` | `String.valueOf(api_key_id)` |

- **파티션 키 선정 근거 (`api_key_id`):** 동일 API Key의 사용량 이벤트를 동일 파티션으로 라우팅하여 컨슈머 배치 내 동일 키 잔액 집계 시 MySQL `api_keys` 행 락 경합을 컨슈머 스레드 간에 제거한다.
- **직렬화 포맷:** UTF-8 JSON (`schema_version: 1`).
```json
{
  "schema_version": 1,
  "request_id": "01945f2c-8a7b-7000-8000-000000000001",
  "api_key_id": 101,
  "model": "gpt-4o-mini-mock",
  "status": "COMPLETED",
  "prompt_tokens": 24,
  "completion_tokens": 64,
  "total_tokens": 88,
  "cost_micros": 42,
  "latency_ms": 185,
  "is_stream": false,
  "upstream_node": "primary",
  "occurred_at": "2026-12-15T03:40:00.123Z"
}
```

#### Producer 설정 및 발행 실패 Fallback 정책
- **Producer 핵심 설정:** `acks=all`, `enable.idempotence=true`, `retries=3`, `linger.ms=10`, `batch.size=65536`, `delivery.timeout.ms=5000`, `request.timeout.ms=2000`.
- **3단계 발행 실패 방어 (Zero-Loss 목표):**
  1. **1차 방어 (Kafka Client):** 내부 재시도 3회(`delivery.timeout.ms=5000`).
  2. **2차 방어 (Redis Fallback List):** 비동기 전송 콜백이 최종 실패하면 이벤트를 `RPUSH tg:fallback:usage_events <json>`으로 적재하고 `tokengate_kafka_fallback_pushed_total` 메트릭을 증가시킨다(최대 100,000건 상한). `gateway-api` 내 스케줄러가 `5s` 주기로 `LPOP` 100건씩 꺼내 Kafka 재발행을 시도한다.
  3. **3차 방어 (로컬 디스크 NDJSON):** Kafka와 Redis가 동시에 다운된 경우, 비동기 전용 스레드가 `./logs/usage-fallback.ndjson`에 append-only로 기록한다(메모리 버퍼 10,000건 초과 시에만 드롭 및 `tokengate_usage_event_dropped_total` 카운트).

#### Consumer (`billing-worker`) 배치 처리, 멱등성 및 DLQ 정책
- **Consumer 핵심 설정:** `enable.auto.commit=false`, `AckMode.MANUAL_IMMEDIATE`, `max.poll.records=500`, `fetch.min.bytes=32768`, `fetch.max.wait.ms=500`, `concurrency=3` (로컬 6파티션 기준 스레드당 2파티션).
- **At-least-once 환경 중복 과금 방지 로직 (단일 트랜잭션 내 처리):**
  1. 배치 내 `request_id` 기준 메모리 중복 제거.
  2. `SELECT request_id FROM usage_logs WHERE request_id IN (...)`으로 이미 DB에 존재하는 `request_id` 조회 후 제외 (중복 재전송 시 불필요한 `api_keys` 잔액 이중 차감 원천 차단).
  3. 신규 `request_id` 목록에 대해 `JdbcTemplate.batchUpdate` (`INSERT IGNORE INTO usage_logs (...) VALUES (...)`, JDBC URL 옵션 `rewriteBatchedStatements=true&useServerPrepStmts=false`) 실행.
  4. 실제로 삽입된(신규) 레코드들의 `cost_micros`를 `api_key_id`별로 메모리 집계한 뒤, **데드락 방지를 위해 `api_key_id ASC` 정렬 순서로** `UPDATE api_keys SET credit_balance_micros = credit_balance_micros - ? WHERE id = ?` 배치 실행.
  5. 트랜잭션 커밋 성공 직후 Kafka 오프셋 수동 커밋(`ack.acknowledge()`).
- **재시도(Backoff) 및 DLQ 이동 조건:**
  - **일시적 오류 (`TransientDataAccessException`, DB Deadlock, Connection Timeout):** 지수 백오프 `1s → 2s → 4s` (최대 3회 재시도).
  - **영구적 오류 (JSON 파싱 실패, FK 위반, 스키마 불일치):** 재시도 없이 즉시 단건 격리.
  - **DLQ 처리:** 배치 실패 시 단건 분할 처리로 정상 레코드는 커밋하고, 최종 실패 레코드만 `llm.usage.dlq`로 발행(헤더: `X-Error-Type`, `X-Retry-Count`, `X-Original-Partition`, `X-Original-Offset`). 별도 DLQ 컨슈머가 `llm.usage.dlq`를 소비해 MySQL `failed_events` 테이블에 `PENDING` 상태로 적재한다.

---

### 5.3 SSE 스트리밍 및 메모리 관리 설계 (Phase 4)

- **스레드 모델 고정:** Spring MVC(`SseEmitter`)를 유지하며 아래 두 프로파일만 비교한다.
  - `thread-platform`: `spring.threads.virtual.enabled=false`, `server.tomcat.threads.max=200`, `server.tomcat.max-connections=8192`, `server.tomcat.accept-count=100`.
  - `thread-virtual`: `spring.threads.virtual.enabled=true`, `server.tomcat.max-connections=16384`.
  - **주의(Pinning 방지):** Virtual Threads 환경에서 업스트림 HTTP 스트리밍 호출 시 `synchronized` 블록 내 I/O 호출을 금지하고 `ReentrantLock` 또는 Lock-free 구조를 사용한다. JVM 옵션 `-Djdk.tracePinnedThreads=short`로 피닝 발생 여부 0건을 검증한다.
- **타임아웃 및 하트비트:**
  - `SseEmitter` 타임아웃: `120,000ms` (2분).
  - 업스트림 HTTP 클라이언트(`java.net.http.HttpClient`): Connect Timeout `2,000ms`, 청크 Read Timeout `15,000ms`.
  - 하트비트: 업스트림으로부터 `15,000ms` 동안 토큰이 도착하지 않으면 `: keep-alive\n\n` 코멘트 프레임 전송.
- **클라이언트 조기 종료(Broken Pipe / Cancellation) 처리 규칙:**
  1. `emitter.send(...)`에서 `IOException` / `AsyncRequestNotUsableException` 발생 또는 `onTimeout` / `onError` 콜백 트리거.
  2. **업스트림 즉시 취소:** 업스트림 `InputStream.close()` 및 HTTP 요청 `cancel(true)` 호출로 `mock-llm`의 불필요한 토큰 생성 중단.
  3. **부분 사용량 정산:** 직전까지 클라이언트에 성공적으로 flush된 `emitted_completion_tokens` 기준으로 `actual_cost_micros` 계산 후 `settle_quota_and_credit.lua` 실행(미사용 예약 토큰 및 잔액 환불).
  4. **이벤트 발행:** `status = CANCELLED`, `completion_tokens = emitted_completion_tokens`로 `llm.usage.events` 발행.
  5. **메모리 회수:** `emitter.complete()` 보장, `AtomicBoolean completed`로 중복 정산/중복 콜백 방지, `tokengate_sse_active_connections` 게이지 감소.
- **업스트림 중도 장애(`drop_after_tokens` / Read Timeout) 및 Circuit Breaker 경계:**
  - HTTP `200 OK` 헤더 전송 후 스트리밍 중도에 업스트림 오류가 발생한 경우, 클라이언트에게 SSE 에러 프레임(`event: error\ndata: {"error":{"code":"UPSTREAM_STREAM_INTERRUPTED","message":"...","request_id":"..."}}\n\n`)을 전송하고 연결을 종료한다.
  - 업스트림 귀책 장애이므로 **예약 토큰 및 잔액을 100% 전액 환불(`actual_tokens = 0`, `cost_micros = 0`)**하고 `usage_logs`에는 `status = FAILED`로 기록한다.
  - **Phase 5 Circuit Breaker 경계:** SSE 요청에서 Circuit Breaker는 **초기 업스트림 HTTP 연결 및 상태 코드 핸드셰이크 구간**을 감싸며, 이 단계에서 429/503/타임아웃 발생 시 즉시 `mock-llm-backup`으로 폴백한다. 스트리밍 시작 이후의 중도 끊김은 중복 청크 오염을 막기 위해 백업으로 재전송하지 않고, Circuit Breaker 실패율 통계에만 반영한다.

---

## 6. 부하 테스트 및 관측 프로토콜 (Before/After 비교 기준)

### 6.1 k6 표준 부하 시나리오 (Phase 1~5 공통)
모든 Phase는 동일한 3종 JSON 시나리오를 실행하며, Phase 4~5에서는 SSE 시나리오를 추가 실행한다.
- **트래픽 키 분포:** 전체 요청의 **20%는 Hot Key 2개(`tg_bench_hot_01~02`)**, **80%는 일반 Key 1,000개 균등 분포** (Phase 1 행 락 경합과 Phase 2 해소를 극명히 대비).
- **프롬프트 캐시 분포 (Phase 2~5):** 전체 요청의 25%는 `temperature: 0.0` + 50종 고정 프롬프트 풀 사용, 75%는 고유 프롬프트(`temperature: 0.7`).
- **Mock LLM 기본 지연:** `delay_ms=30`, `jitter_ms=10`, `max_tokens=64`.

| 시나리오명 | 목적 | 부하 패턴 | 목표 VU / 동시 연결 |
| :--- | :--- | :--- | :--- |
| `01-warmup` | JIT 컴파일, 커넥션 풀 및 캐시 워밍업 | 2분간 `0 → 50 VUs` 선형 증가 | 50 VUs |
| `02-steady` | Phase 간 기준 처리량 및 지연시간 비교 | 5분간 일정 부하 유지 | 200 VUs (JSON) |
| `03-spike` | 급격한 트래픽 급증 시 락/큐/GC 안정성 검증 | `50 → 500 VUs`(1분) → 유지(2분) → `50 VUs`(1분) | Peak 500 VUs |
| `04-sse-concurrency` | Phase 4 스레드 모델별 장기 SSE 한계 측정 | `token_interval_ms=100`, `max_tokens=100` (~10초 연결 유지). 1,000 / 3,000 / 5,000 동시 연결 단계별 3분 유지 | 1,000 ~ 5,000 Concurrent SSE |

### 6.2 Phase별 필수 기록 지표 템플릿
매 Phase 종료 시 `load-test/results/phase-<N>-report.md`에 아래 표를 실측값으로 채워 기록한다.

| 지표 카테고리 | 세부 지표 | Phase 1 (Baseline) | Phase 2 (Redis) | Phase 3 (Kafka+Bulk) | Phase 4 (Platform vs Virtual) | Phase 5 (AWS Isolated) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **Throughput** | `TPS (req/s)` | | | | | |
| **Latency** | `P50 / P95 / P99 (ms)` | | | | | |
| **SSE Latency** | `TTFT P95 (ms)` | N/A | N/A | N/A | | |
| **Reliability** | `Error Rate (%)` | | | | | |
| **DB Pool** | `HikariCP Active / Pending (Max)` | | | | | |
| **JVM Memory** | `Heap Used / Max (MB)` | | | | | |
| **JVM GC** | `GC Pause P99 / Max (ms)` | | | | | |
| **Threads** | `Live Platform / Virtual Threads` | | | | | |
| **MySQL** | `CPU (%) / Row Lock Wait Avg (ms)` | | | | | |
| **Redis** | `Ops/sec / Cache Hit Rate (%) / Mem (MB)` | N/A | | | | |
| **Kafka** | `Max Consumer Lag (msgs)` | N/A | N/A | | | |

### 6.3 Chaos 테스트 3종 시나리오 및 통과 기준 (Acceptance Criteria)

| # | 시나리오 | 장애 주입 방법 | 통과 기준 (Acceptance Criteria) |
| :---: | :--- | :--- | :--- |
| **C-1** | **업스트림 429/503 폭주** | 100 RPS 정상 부하 중 `POST mock-llm:8090/mock/admin/faults`로 `fail_rate=0.8, fail_status=503`을 60초간 주입 후 해제 | 1. 5초 이내 Primary Circuit Breaker `OPEN` 전환 (`failureRateThreshold=50%`, `slidingWindowSize=20`).<br>2. `mock-llm-backup:8091`로 자동 폴백되어 전환 직후 구간 에러율 `< 5%`, 오픈 유지 구간 에러율 `< 1%`.<br>3. 장애 해제 후 30초(`waitDurationInOpenState=15s`) 내 `HALF_OPEN → CLOSED` 자동 복구. |
| **C-2** | **Redis / Kafka 일시 중단** | **(a) Kafka 중단:** 100 RPS 부하 중 `docker stop kafka` 60초 후 재기동.<br>**(b) Redis 중단:** 100 RPS 부하 중 `docker stop redis` 30초 후 재기동. | **(a) Kafka:** 게이트웨이 HTTP `200` 성공률 `>= 99.9%`. 재기동 후 60초 내 Redis Fallback List가 0으로 소진되고, `k6 성공 요청 수 == MySQL usage_logs 증가 건수` (유실 0건).<br>**(b) Redis:** Fail-Closed 동작으로 즉시 `503` 반환, 미처리 `500` 에러 `0%`, 응답 P99 `< 100ms`, 스레드 풀 고갈 없음. 재기동 후 10초 내 정상 복구. |
| **C-3** | **스트리밍 중 클라이언트 대량 이탈** | 동시 SSE 연결 1,000개 수립(`max_tokens=200, token_interval_ms=100`). 2초 경과 시점에 500개 연결을 클라이언트 측에서 강제 종료(TCP Reset/Abort). | 1. 5초 이내 `tokengate_sse_active_connections`가 `~500`으로 감소, 테스트 종료 후 정확히 `0`.<br>2. Full GC 후 JVM Heap 사용량이 테스트 전 베이스라인 대비 `+10%` 이내로 회수 (`SseEmitter` 누수 없음).<br>3. 이탈 500건 모두 `usage_logs.status='CANCELLED'`로 기록되며, 미사용 예약 토큰/잔액 환불 오차 `0 micros`. |

---

## 7. ADR (Architecture Decision Records) 초안

### ADR-001: 왜 처음부터 Kafka와 Redis를 넣지 않고 Phase 1을 동기 RDB로 두는가?
- **Context:** LLM 게이트웨이의 병목 개선 효과를 수치로 증명하려면 "개선 전"의 객관적 기준선(Baseline)이 필요하다.
- **Decision:** Phase 1을 의도적으로 동기 JPA + MySQL 비관적 행 락(`FOR UPDATE`) 구조로 구현하고, Phase 2(Redis)와 Phase 3(Kafka)를 순차적으로 분리 도입한다.
- **Trade-offs:** 초기 구현을 이후 단계에서 리팩토링하는 비용이 발생하지만, "캐시 도입의 순수 효과"와 "비동기 쓰기 분리의 순수 효과"를 각각 독립 변인으로 분리 측정할 수 있다.

### ADR-002: 왜 JPA `saveAll()` 대신 JDBC Bulk Insert를 비교하는가?
- **Context:** MySQL `AUTO_INCREMENT`(`GenerationType.IDENTITY`) 전략에서 Hibernate는 엔티티 ID를 즉시 알기 위해 Batch Insert를 비활성화하고 건별 `INSERT`를 실행한다.
- **Decision:** `billing-worker`에서 `usage_logs` 대량 적재 시 `JdbcTemplate.batchUpdate` + `rewriteBatchedStatements=true` 기반의 Multi-row Bulk Insert를 기본 채택하되, `jpa-saveall` 프로파일을 함께 두어 동일 배치(500건)의 처리량과 MySQL CPU 사용률을 직접 비교한다.
- **Trade-offs:** JDBC Bulk Insert는 SQL을 직접 관리해야 하므로 엔티티 매핑 편의성이 떨어지지만, 쓰기 전용 원장 테이블(`usage_logs`)은 도메인 변경이 거의 없으며 5~10배 이상의 적재 처리량 향상을 얻을 수 있다.

### ADR-003: 왜 실제 vLLM 상시 운영 대신 Mock LLM 하이브리드 방식을 택했는가?
- **Context:** 실제 GPU 기반 vLLM 상시 운영은 시간당 인프라 비용이 높고, 모델 추론 시간의 비결정성 때문에 게이트웨이 자체의 병목과 GPU 병목을 분리하기 어렵다.
- **Decision:** 결정론적 지연(`delay_ms`), 토큰 간격(`token_interval_ms`), 장애율(`fail_rate`)을 정확히 제어할 수 있는 경량 `mock-llm`을 Java 25 Virtual Threads로 구현해 주 벤치마크 업스트림으로 사용한다.
- **Trade-offs:** 실제 토큰화(BPE) 연산 부하는 단순화된 토큰 카운터로 대체되지만, 게이트웨이의 네트워크 I/O, 락, 캐시, 메시징, SSE 메모리 병목을 100% 재현 가능하고 비용 없이 반복 측정할 수 있다.

### ADR-004: 정적 메타데이터와 동적 잔액 분리 및 정합성 모델 선택
- **Context:** `api_keys` 테이블에 정적 메타데이터와 실시간 변경되는 `credit_balance_micros`가 함께 존재하면, Phase 1에서는 행 락 경합이 발생하고 Phase 2에서는 캐시 무효화 폭주가 발생한다.
- **Decision:** 정적 메타데이터(`tg:apikey:meta:*`)와 동적 잔액(`tg:apikey:credit:*`)을 분리하고, Phase 2~5에서는 **Redis Lua Script 기반 원자적 선차감·사후 정산**을 채택한다. MySQL `api_keys.credit_balance_micros`는 Phase 3부터 `billing-worker`가 `usage_logs` 적재와 동일 트랜잭션으로 비동기 동기화하는 최종 원장(Source of Truth) 역할을 맡는다.
- **Trade-offs:** Bounded Eventual Consistency(주기적 잔액 동기화 후 초과 사용 허용) 방식보다 Lua 정산 구현 복잡도가 높으나, 악의적 동시 폭주 요청 시 잔액 마이너스(초과 과금)를 원천 차단할 수 있다. 단, Redis 장애 후 복구 시점에는 Kafka 미소비 분만큼 일시적 잔액 차이가 발생할 수 있으므로 `billing-worker` Lag 해소 후 키를 재하이드레이션한다.

### ADR-005: 왜 Phase 4에서 WebFlux 전면 재작성 대신 Spring MVC + Java 25 Virtual Threads를 비교하는가?
- **Context:** 장기 SSE 커넥션 처리 시 기존 Tomcat Platform Thread Pool은 동시 연결 수만큼 스레드가 블로킹되어 스레드 풀 고갈 및 스택 메모리 급증을 유발한다.
- **Decision:** `gateway-api`를 Spring WebFlux로 전면 재작성하지 않고 Spring MVC 구조를 유지한 채, `Platform Thread Pool` vs `Java 25 Virtual Threads`를 설정 전환만으로 동일 코드베이스에서 대조 벤치마크한다.
- **Trade-offs:** Netty Event Loop 기반 WebFlux 대비 극한 동시 연결(수만 건 이상)에서는 약간의 힙 오버헤드가 있을 수 있으나, JDBC/Resilience4j 등 기존 블로킹 생태계와 완벽히 호환되며 코드 변경 없이 스레드 모델 자체의 성능 차이를 공정하게 검증할 수 있다.
