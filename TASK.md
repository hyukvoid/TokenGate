# TokenGate 실행 계획서 (`TASK.md`)

> **기준 문서:** [SPEC.md](./SPEC.md)
> **운영 원칙:** 단일 `main` 브랜치에서 `Spring Profile(phase1~phase5)` + 전략 패턴으로 모든 Phase 구현을 공존시킨다. 각 Phase의 **Gate(자동화 테스트 + 정량 지표 기록 + 사용자 승인)**를 통과하고 Git Tag(`phase1`~`phase5`)를 부여한 뒤에만 다음 Phase로 진입한다.

---

## 전체 진행 현황판

| Phase | 목표 | Spring Profile | Git Tag | 상태 |
| :---: | :--- | :--- | :---: | :---: |
| **Phase 0** | 프로젝트 부트스트랩 & 관측 인프라 | `local` | `phase0` | `[x]` |
| **Phase 1** | Baseline (의도적 동기 RDB 병목 재현) | `phase1` | `phase1` | `[x]` |
| **Phase 2** | Redis 캐시 & Lua Script 원자적 한도/잔액 제어 | `phase2` | `phase2` | `[x]` |
| **Phase 3** | Kafka 비동기 과금 파이프라인 & JDBC Bulk Insert | `phase3`, `jdbc-bulk` / `jpa-saveall` | `phase3` | `[x]` |
| **Phase 4** | SSE 스트리밍 & Platform vs Virtual Threads 메모리 튜닝 | `phase4`, `thread-platform` / `thread-virtual` | `phase4` | `[x]` |
| **Phase 5** | Chaos 테스트 3종 & AWS EC2·RDS 단기 격리 실측 | `phase5` | `phase5` | `[ ]` |

---

## Phase 0: 프로젝트 부트스트랩 & 관측 인프라

### 작업 티켓
- [x] **T0-1. Gradle 멀티모듈 초기화**
  - Java 25 (LTS) 툴체인 및 Spring Boot 4.2.x 공식 호환 의존성만 사용해 루트 `settings.gradle.kts`, `build.gradle.kts` 구성.
  - 하위 모듈 생성: `gateway-api` (`:8080`), `billing-worker` (`:8081`), `mock-llm` (`:8090`), 디렉토리 `load-test/`.
  - `gateway-api`는 Spring MVC(`spring-boot-starter-web`)로 고정하고 WebFlux 의존성을 배제한다.
- [x] **T0-2. Docker Compose 인프라 & 리소스 상한선 고정**
  - 루트 `docker-compose.yml` 작성: MySQL 8.4 (`1536m`, `innodb_buffer_pool_size=768M`), Redis 7 (`640m`, `--maxmemory 512mb --maxmemory-policy volatile-lru`; TTL 없는 잔액 키·Kafka Fallback List 축출 방지), Apache Kafka KRaft (`1024m`, `KAFKA_HEAP_OPTS="-Xms512m -Xmx512m"`), Prometheus (`512m`, scrape `5s`), Grafana (`384m`).
  - 애플리케이션 컨테이너/실행 스크립트에 `SPEC.md` 0.2절 기준 JVM 힙(`gateway-api` `-Xms512m -Xmx512m`, `billing-worker` `-Xms384m -Xmx384m`, `mock-llm` `-Xms256m -Xmx256m`) 고정.
  - Prometheus `prometheus.yml` 및 Grafana 데이터소스·기본 대시보드(JVM, HikariCP, MySQL, Redis, Kafka) 프로비저닝 파일 구성.
- [x] **T0-3. Flyway DB 마이그레이션 & 시딩 구성**
  - `gateway-api`에 Flyway 활성화 및 `V1__init_schema.sql` (`api_keys`, `usage_logs`, `failed_events` DDL 및 인덱스) 작성.
  - `V2__seed_api_keys.sql` 작성: 테스트용 API Key **1,002개** 시딩 (Hot Key 2개 + 일반 분산 Key 998개 + 한도/잔액 고갈 검증 Key 2개; SHA-256 해시 및 결정론적 원문 키 목록을 `load-test/data/api-keys.json`과 동기화).
  - `billing-worker`는 `spring.flyway.enabled=false`로 명시적 비활성화.
  - `gateway-api` 기동 시 MySQL 8.4에 테이블 3개와 시딩 데이터 1,002건이 정상 생성되는지 검증.
- [x] **T0-4. 관측성 기본기 (`request_id` MDC & Actuator/Prometheus)**
  - `gateway-api`에 서블릿 필터(`RequestIdMdcFilter`) 구현: `X-Request-Id` 헤더 수신(미전달 시 UUIDv7 생성) → SLF4J MDC(`request_id`, `api_key_id`) 주입 및 JSON 구조화 로그 출력 + 응답 헤더 `X-Request-Id` 반환.
  - 전 모듈(`/actuator/health`, `/actuator/prometheus`) 노출 및 Prometheus 타겟 `UP` 확인.
- [x] **T0-5. Testcontainers 베이스 및 GitHub Actions CI 구축**
  - Testcontainers(MySQL 8.4, Redis 7, Kafka KRaft) 공통 추상 테스트 클래스를 **Singleton Container 패턴**으로 구현(GitHub Actions 메모리 절약)하고 스모크 통합 테스트 작성.
  - `.github/workflows/ci.yml` 작성: PR / `main` push 시 Java 25 셋업 → `./gradlew clean test` 자동 실행.

### Phase 0 Gate
1. **완료 조건 (Definition of Done)**
   - `./gradlew clean build` 및 Testcontainers 스모크 테스트 100% 통과, GitHub Actions CI 녹색 통과.
   - `docker compose up -d` 후 MySQL(`api_keys` 1,002건), Redis(`maxmemory 512mb`, `volatile-lru`), Kafka(KRaft), Prometheus(전 타겟 `UP`), Grafana 기동 확인.
   - `git tag phase0` 생성.
2. **필수 기록 지표** *(부하 전 유휴 베이스라인 기록)*
   - `TPS`: N/A (Health check 확인) | `P50/P95/P99`: N/A | `Error Rate`: 0%
   - `HikariCP`: Idle/Active 초기 커넥션 수 | `JVM Heap/GC`: 기동 직후 Used Heap (MB) | `DB CPU/Lock`: Idle CPU (%) | `Kafka Lag`: N/A
3. **다음 Phase 진입 전 체크 (사용자 승인 필요)**
   - [ ] 로컬 머신에서 `docker-compose.yml`의 고정 메모리 상한선(총 ~4.1GB 인프라 + ~1.4GB 앱)으로 모든 컨테이너가 OOM 없이 안정 기동되는가?
   - [ ] `V2__seed_api_keys.sql`의 1,002개 시딩 키 구성(Hot 2 / 일반 998 / 엣지 2)과 초기 잔액이 이후 Phase 1~5 부하 테스트에 충분한가?

---

## Phase 1: Baseline (의도적 동기 RDB 병목 재현)

### 작업 티켓
- [x] **T1-1. `mock-llm` 지연·장애 시뮬레이션 서버 구현**
  - `POST /mock/completions` 구현: `delay_ms`, `jitter_ms`, `token_interval_ms`, `max_tokens`, `fail_rate`, `fail_status`(429/503), `drop_after_tokens` 파라미터 지원.
  - `POST /mock/admin/faults` 런타임 전역 장애 주입/해제 API 구현.
  - `mock-llm`에 Java 25 Virtual Threads를 활성화하여 업스트림 자체가 벤치마크 병목이 되지 않도록 격리.
- [x] **T1-2. `gateway-api` 핵심 전략 인터페이스 및 공통 API 계약 구현**
  - Phase별 교체를 위한 전략 인터페이스 정의: `ApiKeyAuthStrategy`, `QuotaAndCreditStrategy`, `UsageRecordingStrategy`, `UpstreamClientStrategy`.
  - `POST /v1/chat/completions` (JSON 모드), `GET /v1/usage/summary`, 정수 비용 계산기(`cost_micros`), 결정론적 `prompt_tokens` 휴리스틱(`((total_chars + 3) / 4) + (messages.size() * 4) + 3`), 공통 에러 응답 핸들러(`400/401/402/429/502/503/504`) 구현.
- [x] **T1-3. `phase1` 프로필 동기식 RDB(JPA) 전략 구현**
  - 매 요청마다 JPA로 `api_keys` 조회(`key_hash`).
  - `usage_logs` 최근 1분 집계 쿼리로 RPM/TPM 검증.
  - **의도적 행 락 경합:** `SELECT ... FROM api_keys WHERE id = ? FOR UPDATE`로 비관적 락 획득 후 잔액 검증·차감.
  - `mock-llm` 동기 HTTP 호출 후 JPA `usageLogRepository.save()` 단건 동기 INSERT.
- [x] **T1-4. Phase 1 Testcontainers 통합 테스트 작성**
  - 정상 과금(`cost_micros` 정확성), `401`(미등록/비활성 키), `402`(잔액 부족), `429`(RPM/TPM 초과), `GET /v1/usage/summary` 집계 정확성 검증.
- [x] **T1-5. k6 공통 부하 스크립트 작성 및 Baseline 실측**
  - `load-test/scripts/`에 공통 스크립트 3종 작성: `01-warmup.js` (2분, 0→50 VU), `02-steady.js` (5분, 200 VU), `03-spike.js` (50→500→50 VU).
  - 트래픽 키 분포 적용: Hot Key 2개 20% + 일반 Key 998개 80%, `mock-llm` `delay_ms=30, jitter_ms=10, max_tokens=64`.
  - Phase 1 실행 후 `load-test/results/phase-1-report.md`에 수치 및 Grafana/InnoDB Row Lock 스크린샷 기록.

### Phase 1 Gate
1. **완료 조건 (Definition of Done)**
   - Phase 1 통합 테스트 및 CI 100% 통과.
   - k6 3종 시나리오(`warmup`, `steady`, `spike`) 완주 및 `phase-1-report.md` 작성 완료.
   - Hot Key 동시 요청 시 InnoDB Row Lock Wait 및 HikariCP Pending 증가 현상이 수치로 재현됨을 확인.
   - `git tag phase1` 생성.
2. **필수 기록 지표** (`load-test/results/phase-1-report.md`)
   - `TPS` (req/s) | `P50 / P95 / P99` (ms) | `Error Rate` (%)
   - `HikariCP` (Active Max / Pending Max) | `JVM Heap / GC` (Used MB / GC Pause P99·Max ms) | `DB CPU / Lock` (MySQL CPU % / InnoDB Row Lock Wait Avg ms & count) | `Kafka Lag`: N/A
3. **다음 Phase 진입 전 체크 (사용자 승인 필요)**
   - [ ] Phase 1 Baseline에서 의도한 병목(Hot Key Row Lock 대기, HikariCP 커넥션 고갈)이 충분히 명확한 수치로 관측되었는가? (병목이 미미하면 `02-steady` VU나 Hot Key 비율을 조정한 뒤 고정해야 함)

---

## Phase 2: Redis 캐시 & Lua Script 원자적 한도/잔액 제어

### 작업 티켓
- [x] **T2-1. 정적 API Key 메타데이터 캐시 및 Cache Stampede 방어**
  - `phase2` 프로필용 `RedisApiKeyAuthStrategy` 구현: `tg:apikey:meta:{key_hash}` (JSON, TTL `300s + jitter 0~30s`), 미존재 키 네거티브 캐싱(`"__NULL__"`, TTL `30s`).
  - 캐시 미스 시 `tg:lock:hydrate:{entity}:{id}` (`SET NX PX 3000`) 단발 락 + `50ms × 3회` 재조회 + DB 폴백 Bulkhead(동시 20) 구현.
- [x] **T2-2. Lua Script 기반 원자적 RPM/TPM 예약·사후 정산 및 잔액 선차감**
  - `reserve_quota_and_credit.lua`: RPM(+1), TPM(+`prompt_tokens + max_tokens`), 잔액(`tg:apikey:credit:{api_key_id}` 선차감)을 단일 원자 연산으로 처리. 잔액 키 미스(`-1`) 시 DB 하이드레이션 후 재시도.
  - `settle_quota_and_credit.lua`: 응답 완료/실패 시 미사용 TPM 및 차액 잔액 환불 (`tg:settled:{request_id}` `SET NX EX 300`으로 중복 환불 멱등성 보장).
- [x] **T2-3. 10초 주기 Write-Back 잔액 동기화 배치 구현**
  - 요청 경로에서 MySQL `api_keys.credit_balance_micros` 동기 `UPDATE` 완전 제거.
  - 확정된 실사용 차감액을 메모리/Redis 델타 버퍼에 누적한 뒤 **10초 주기 스케줄러**로 `api_key_id ASC` 정렬 순서 배치 `UPDATE` 수행 (Phase 3 진입 시 비활성화되도록 프로필 격리).
  - `usage_logs` INSERT는 Phase 3와의 순수 비교를 위해 Phase 2에서 동기 INSERT 유지.
- [x] **T2-4. 프롬프트 캐시 및 Redis 장애 정책(Fail-Open / Fail-Closed) 구현**
  - 조건: `temperature == 0`, `stream == false`, 응답 크기 `<= 16,384 bytes`.
  - 순서: 인증 통과 → `tg:cache:prompt:{sha256}` 선조회 → HIT 시 **RPM만 `+1` 차감, TPM `0`, `cost_micros = 0`**으로 즉시 반환(`X-Cache-Status: HIT`, `usage_logs.status = CACHE_HIT`).
  - 장애 정책: 프롬프트 캐시 `Fail-Open`, 메타 캐시 `DB Fallback(Bulkhead 20)`, RPM/TPM/잔액 예약 기본 `Fail-Closed (503)` + 설정 토글(`tokengate.redis.rate-limit-fail-policy`).
- [x] **T2-5. Testcontainers 동시성 및 정합성 통합 테스트**
  - 동일 Hot Key에 대해 50개 동시 스레드로 잔액 경계치 요청 실행 → **잔액 초과 차감(음수) 0건**, `402` 정확한 반환 검증.
  - 동일 `request_id` 사후 정산 중복 호출 시 이중 환불 0건 검증.
  - Prompt Cache HIT 시 `cost_micros=0`, RPM 증가, 16KB 초과 응답 미캐싱 검증.
- [x] **T2-6. 동일 k6 스크립트 재측정 및 Phase 1 대비 비교표 작성**
  - `01-warmup`, `02-steady`, `03-spike` (프롬프트 캐시 25% 히트 분포 포함) 실행 후 `load-test/results/phase-2-report.md` 기록.

### Phase 2 Gate
1. **완료 조건 (Definition of Done)**
   - Testcontainers 동시성 테스트(초과 차감 0건, 멱등 정산) 및 CI 100% 통과.
   - Phase 1 대비 Hot Key InnoDB Row Lock Wait 사실상 `0ms` 달성, 캐시 히트 경로 P99 `< 15ms` 확인.
   - `phase-2-report.md`에 Phase 1 vs Phase 2 비교표 기록 완료.
   - `git tag phase2` 생성.
2. **필수 기록 지표** (`load-test/results/phase-2-report.md`)
   - `TPS` | `P50 / P95 / P99` (전체 및 Cache HIT 분리) | `Error Rate`
   - `HikariCP` (Active / Pending) | `JVM Heap / GC` | `DB CPU / Lock` (Row Lock Wait 감소 폭) | `Redis` (Ops/sec, Hit Rate %, Evicted Keys, Mem MB) | `Kafka Lag`: N/A
3. **다음 Phase 진입 전 체크 (사용자 승인 필요)**
   - [ ] Phase 2에서 MySQL 행 락이 제거된 뒤, 남은 병목이 `usage_logs` 동기 INSERT로 명확히 이동했음이 지표로 확인되었는가?
   - [ ] `maxmemory 512mb` + `volatile-lru` 환경에서 테스트 중 의도치 않은 잔액 키 축출이나 메모리 급증이 발생하지 않았는가?

---

## Phase 3: Kafka 비동기 과금 파이프라인 & Bulk Insert

### 작업 티켓
- [x] **T3-1. Kafka 토픽 구성 및 `gateway-api` 비동기 Producer + 3단계 Fallback 구현**
  - 토픽 생성 스크립트/Admin 설정: `llm.usage.events` (파티션 6, RF 1, `lz4`, 파티션 키=`api_key_id`), `llm.usage.dlq` (파티션 3, RF 1).
  - `phase3` 프로필 `KafkaUsageRecordingStrategy` 구현: `acks=all`, `enable.idempotence=true`, `linger.ms=10`, `batch.size=65536`, `delivery.timeout.ms=5000`.
  - Phase 2의 10초 Write-Back 배치 비활성화(잔액 원장 동기화를 `billing-worker`로 완전 이관).
  - **발행 실패 Fallback 방어:** 1차 Kafka 재시도 → 2차 Redis Fallback List(`RPUSH tg:fallback:usage_events`, 5초 주기 100건 드레이너) → 3차 로컬 NDJSON 파일(`./logs/usage-fallback.ndjson`) 및 메트릭(`tokengate_kafka_fallback_pushed_total`, `tokengate_usage_event_dropped_total`).
- [x] **T3-2. `billing-worker` 배치 컨슈머 구현 (JPA `saveAll()` vs JDBC Bulk Insert 스위치)**
  - `enable.auto.commit=false`, `AckMode.MANUAL_IMMEDIATE`, `max.poll.records=500`, `concurrency=3`.
  - 전략 스위치 프로필 구현:
    - `jpa-saveall`: JPA `usageLogRepository.saveAll()` 비교 기준선.
    - `jdbc-bulk` (기본): `JdbcTemplate.batchUpdate` (`INSERT IGNORE INTO usage_logs ...`, `rewriteBatchedStatements=true`).
  - **멱등성 원장 동기화:** 배치 내 `request_id` 중복 제거 → DB 기존재 `request_id` 선조회 제외 → 신규 삽입 건에 대해서만 `api_key_id ASC` 정렬 순서로 `api_keys.credit_balance_micros` 배치 차감 → 트랜잭션 커밋 직후 오프셋 수동 커밋.
- [x] **T3-3. 재시도(Backoff) 및 DLQ → `failed_events` 영속화 구현**
  - 일시적 DB 오류 지수 백오프(`1s → 2s → 4s`, 최대 3회), 영구 오류 즉시 단건 격리 → `llm.usage.dlq` 발행(원본 파티션/오프셋/예외 헤더 포함).
  - DLQ 컨슈머가 `llm.usage.dlq` 소비 후 MySQL `failed_events` 테이블에 `PENDING` 상태로 적재.
- [x] **T3-4. Testcontainers 통합 테스트 (멱등성, Fallback, DLQ)**
  - 동일 `request_id` 이벤트 2회 발행 시 `usage_logs` 1건만 적재 & `api_keys.credit_balance_micros` 1회만 차감됨을 검증.
  - 의도적 오류 페이로드(미존재 `api_key_id` 등) 발행 시 `llm.usage.dlq` 이동 및 `failed_events` 적재 검증.
  - 10만 건 더미 이벤트 적재 벤치마크로 `jpa-saveall` vs `jdbc-bulk` 처리량(rows/sec) 및 소요 시간 비교.
- [x] **T3-5. 동일 k6 스크립트 재측정 및 Consumer Lag 해소 시간 기록**
  - `01-warmup`, `02-steady`, `03-spike` 실행 후 `load-test/results/phase-3-report.md`에 Phase 1~3 누적 비교표 및 `jpa-saveall` vs `jdbc-bulk` 비교 결과 기록.
- [x] **T3-6. 클라이언트 `Idempotency-Key` 재시도 멱등성 구현 및 검증**
  - `POST /v1/chat/completions`에서 `Idempotency-Key` 헤더 지원(`tg:idem:{api_key_id}:{sha256}`, 진행 중 `SET NX EX 30` → 동시 중복 시 `409 Conflict`, 완료 후 응답 캐시 `TTL 600s` → 재시도 시 `X-Idempotency-Replayed: true` 반환·중복 과금/업스트림 호출 0건, 실패 시 락 해제).
  - Testcontainers 통합 테스트(순차 재시도, 동시 10스레드 경합, 실패 후 재시도) 통과.
- [x] **T3-7. Phase 2↔3 무중단 전환/롤백 검증 및 전 계좌 1,002개 잔액 대사 스크립트**
  - `scripts/reconcile-balances.ps1` 작성: 전 계좌 1,002개의 `초기 시딩 잔액 - SUM(usage_logs.cost_micros) == api_keys.credit_balance_micros` 및 Redis `tg:apikey:credit:{id}` 일치(오차 `0 micros`) 자동 검증.
  - Phase 2 → Phase 3 전환 및 Phase 3 → Phase 2 롤백 실전 트래픽 시나리오 수행 후 전 계좌 1,002개 오차 `0` 확인 및 `phase-3-report.md` 기록.
- [ ] **T3-6. 클라이언트 재시도 멱등성 (`Idempotency-Key`)**
  - 요청 헤더 `Idempotency-Key` 수신 시 Redis에 처리 상태(`IN_PROGRESS` / `COMPLETED` + 직렬화 응답, TTL `24h`)를 저장한다.
  - 클라이언트 네트워크 단절로 동일 요청이 재전송되어도 LLM 이중 호출 및 잔액 이중 차감이 0건이며, 기존 응답이 안전하게 반환됨을 Testcontainers 통합 테스트로 검증한다.
- [ ] **T3-7. 실무 운영 훈련: Phase 2→3 무중단 전환·롤백 & 전 계좌 정산 대사**
  - **무중단 전환/롤백:** k6 트래픽이 흐르는 상태에서 `phase2`(10초 Write-Back) → `phase3`(Kafka)로 인스턴스 전환 및 장애 가정 롤백 수행 시 HTTP 5xx 0건, 10초 배치 버퍼 유실 0건, 중복 과금 0건을 검증한다.
  - **정산 대사 스크립트(`scripts/reconcile-ledger.sql` 또는 실행 스크립트):** 부하·전환 종료 후 전체 1,002개 계좌에 대해 `초기 잔액 - SUM(usage_logs.cost_micros) == api_keys.credit_balance_micros` 오차 `0 micros`임을 자동 검증하고 결과를 `phase-3-report.md`에 기록한다.

### Phase 3 Gate
1. **완료 조건 (Definition of Done)**
   - Testcontainers 멱등성(`request_id` 및 `Idempotency-Key` 재시도 이중 호출·이중 차감 0건)·DLQ 통합 테스트 및 CI 100% 통과.
   - `gateway-api` HikariCP Active 커넥션 사용량이 Phase 2 대비 대폭 감소(요청 경로 DB 쓰기 제거) 및 `jdbc-bulk`가 `jpa-saveall` 대비 유의미한 처리량 우위 증명.
   - 부하 종료 후 `Kafka Consumer Lag == 0` 도달 시간 기록 및 `성공 요청 수 == usage_logs 적재 건수` 일치 확인.
   - Phase 2→3 무중단 전환·롤백 훈련 통과(HTTP 5xx 0건, 10초 배치 버퍼 유실 0건, 중복 과금 0건) 및 전체 1,002개 계좌 정산 대사 오차 `0 micros` 확인.
   - `git tag phase3` 생성.
2. **필수 기록 지표** (`load-test/results/phase-3-report.md`)
   - `TPS` | `P50 / P95 / P99` | `Error Rate`
   - `HikariCP` (`gateway-api` / `billing-worker` 각각) | `JVM Heap / GC` | `DB CPU / Lock` | `Kafka Lag` (Peak Lag & 부하 종료 후 0 도달 시간)
   - 보조 표: 10만 건 기준 `jpa-saveall` vs `jdbc-bulk` (소요 시간, rows/sec, MySQL CPU %)
   - 운영 훈련 및 대사 지표: Phase 2→3 전환·롤백 중 HTTP 5xx / 유실 / 중복 과금 건수(`0`), 전 계좌(1,002개) 정산 대사 오차(`0 micros`), `Idempotency-Key` 재시도 중복 차단 검증 결과
3. **다음 Phase 진입 전 체크 (사용자 승인 필요)**
   - [ ] `gateway-api`에서 Kafka 발행 후 응답 반환까지의 오버헤드와 `billing-worker`의 Lag 해소 속도가 목표 범위 내에 있는가?
   - [ ] Phase 4 SSE 부하 진입 전, 로컬 리소스 상한(`gateway-api` `-Xmx512m`)에서 JSON 최대 TPS와 메모리 여유분이 확인되었는가?

---

## Phase 4: SSE 스트리밍 & JVM·커넥션 메모리 튜닝

### 작업 티켓
- [x] **T4-1. `POST /v1/chat/completions` (`stream: true`) SSE 스트리밍 구현**
  - Spring MVC `SseEmitter` (`timeout=120,000ms`) + `java.net.http.HttpClient` (`connectTimeout=2s`, 청크 `readTimeout=15s`) 기반 스트리밍 프록시 구현.
  - 응답 헤더(`text/event-stream`, `Cache-Control: no-cache`, `X-Accel-Buffering: no`), 청크 중계, 15초 유휴 하트비트(`: keep-alive\n\n`), 종료 프레임(`data: [DONE]\n\n`) 구현.
  - `synchronized` 내 블로킹 I/O 배제 및 JFR `jdk.VirtualThreadPinned` 이벤트 0건 확인.
- [x] **T4-2. 클라이언트 조기 이탈 및 업스트림 중도 장애 정산/리소스 회수 구현**
  - **클라이언트 강제 이탈(`IOException` / Broken Pipe / `onTimeout`):** 업스트림 `InputStream.close()` & 요청 즉시 취소 → 전송 완료된 `emitted_completion_tokens` 기준 사후 정산(`settle_quota_and_credit.lua`) → Kafka `status = CANCELLED` 발행 → `SseEmitter` 해제 및 `tokengate_sse_active_connections` 감소.
  - **업스트림 중도 장애(`drop_after_tokens` / Read Timeout):** `event: error` 프레임 전송 후 종료 → 업스트림 귀책으로 **100% 전액 환불(`cost_micros = 0`)** → Kafka `status = FAILED` 발행.
  - `AtomicBoolean completed`로 중복 콜백/중복 정산 방지.
- [x] **T4-3. Testcontainers SSE 통합 테스트 작성**
  - 정상 SSE 스트리밍(`TTFT`, 최종 `usage`, `COMPLETED` 원장 적재) 검증.
  - 클라이언트 중도 이탈 시 `CANCELLED` 원장 적재 및 미사용 토큰/잔액 정확 환불 검증.
  - 업스트림 `drop_after_tokens=10` 설정 시 `event: error` 수신, `FAILED` 적재 및 전액 환불 검증.
- [x] **T4-4. `Platform Thread Pool` vs `Java 25 Virtual Threads` 동시 SSE 부하 비교 & JFR 프로파일링**
  - `load-test/scripts/04-sse-concurrency.js` 작성 (`token_interval_ms=100`, `max_tokens=100` → 약 10초 연결 유지, 동시 1,000 / 3,000 / 5,000 커넥션 단계별 3분 유지).
  - `thread-platform` (`server.tomcat.threads.max=200` + `SseEmitter` 스트리밍 중계용 고정 200 Platform ThreadPool Executor) vs `thread-virtual` (`spring.threads.virtual.enabled=true` + `SseEmitter` 스트리밍 중계용 `Executors.newVirtualThreadPerTaskExecutor()`) 동일 조건 실행 (`-Xmx512m` 기본 + `-Xmx256m` 한계 테스트).
  - 두 모델 모두 JFR(`-XX:StartFlightRecording`) 덤프 수집 후 힙 할당률, 스레드 수, GC Pause, `jdk.VirtualThreadPinned` 이벤트, TTFT P95, 커넥션 실패율 대조 결과를 `load-test/results/phase-4-report.md`에 기록.
- [ ] **T4-5. Graceful Shutdown 검증 (배포 중 SIGTERM 시뮬레이션)**
  - `gateway-api`, `billing-worker`에 `server.shutdown=graceful` 및 `spring.lifecycle.timeout-per-shutdown-phase=30s`를 적용한다.
  - SSE 스트리밍 및 JSON 부하 도중 `SIGTERM` 전달 시 신규 요청은 거절하되, 진행 중인 요청·SSE 부분 정산·Kafka 오프셋 커밋을 완료한 뒤 정상 종료(비정상 끊김 및 미정산 0건)됨을 검증한다.

### Phase 4 Gate
1. **완료 조건 (Definition of Done)**
   - SSE 정상/이탈/중도장애 통합 테스트 및 CI 100% 통과.
   - JFR 덤프에서 `jdk.VirtualThreadPinned` 이벤트 0건 확인.
   - `thread-platform` vs `thread-virtual` 비교표 및 JFR 힙/GC 프로파일링 분석을 `phase-4-report.md`에 기록 완료.
   - 부하 종료 후 `tokengate_sse_active_connections == 0` 및 Full GC 후 힙 회수(누수 없음) 확인.
   - `gateway-api`·`billing-worker` `SIGTERM` Graceful Shutdown 검증 통과(신규 요청 거절, 진행 중 요청·SSE 부분 정산·Kafka 오프셋 커밋 완료 후 정상 종료, 비정상 끊김 및 미정산 0건).
   - `git tag phase4` 생성.
2. **필수 기록 지표** (`load-test/results/phase-4-report.md`)
   - `TPS / 동시 SSE 유지 수` | `TTFT P50 / P95 / P99` | `Error Rate`
   - `HikariCP` | `JVM Heap / GC` (Used/Max MB, Allocation Rate MB/s, GC Pause P99·Max ms, Live Platform vs Virtual Threads) | `DB CPU / Lock` | `Kafka Lag`
   - Graceful Shutdown 지표: `SIGTERM` 수신 후 완전 종료 소요 시간(s), 진행 중 JSON/SSE 비정상 끊김 건수(`0`), 미정산·미커밋 건수(`0`)
3. **다음 Phase 진입 전 체크 (사용자 승인 필요)**
   - [ ] `thread-platform`의 스레드 풀 고갈/타임아웃 지점과 `thread-virtual`의 개선 폭이 정량적으로 명확히 대비되었는가?
   - [ ] Phase 5 Chaos 테스트 및 AWS 단기 실측에 투입할 최종 `gateway-api` 기본 스레드 모델(`thread-virtual`)과 JVM 옵션을 확정할 수 있는가?

---

## Phase 5: Chaos 테스트 & AWS EC2·RDS 단기 실측

### 작업 티켓
- [ ] **T5-1. Resilience4j Circuit Breaker & `mock-llm-backup` 폴백 구현 (Slow Call 회색 장애 방어 포함)**
  - `docker-compose.yml`에 `mock-llm-backup` (`:8091`) 추가.
  - `phase5` 프로필에 Spring Boot 4.2 호환성을 위해 `resilience4j-spring-boot3` 스타터 대신 `resilience4j-circuitbreaker` 코어 라이브러리를 프로그래밍 방식으로 직접 적용 (`failureRateThreshold=50%`, **`slowCallRateThreshold=50%`**, **`slowCallDurationThreshold=3s`**, `slidingWindowSize=20`, `waitDurationInOpenState=15s`, `permittedNumberOfCallsInHalfOpenState=5`).
  - JSON 요청 및 SSE 초기 연결/핸드셰이크 구간에서 Primary 429/503/타임아웃 폭주뿐 아니라 에러 없이 응답만 느려지는 **Slow Call 회색 장애** 발생 시에도 자동 차단 후 `mock-llm-backup`으로 폴백. (SSE 중도 끊김은 재전송 없이 실패율 통계에만 반영)
- [ ] **T5-2. Chaos 테스트 4종 스크립트 작성 및 통과 검증 (Toxiproxy 네트워크 장애 & Slow Call 포함)**
  - `docker-compose.yml`에 `ghcr.io/shopify/toxiproxy` 컨테이너를 추가해 `gateway-api` ↔ `mock-llm`/`Redis`/`MySQL` 구간에 네트워크 계층 장애를 주입할 수 있게 구성한다.
  - `load-test/scripts/chaos-1-upstream-storm.js`: 100 RPS 중 `mock-llm` `fail_rate=0.8, fail_status=503` 60초 주입 → 5초 내 CB 오픈, 전환 직후 에러율 `< 5%`, 오픈 구간 `< 1%`, 해제 후 30초 내 자동 복구 검증.
  - `load-test/scripts/chaos-2-infra-outage.sh`:
    - (a) Kafka 60초 중단 → 게이트웨이 HTTP 200 `>= 99.9%`, 재기동 60초 내 Redis Fallback List 소진 & 유실 0건 검증.
    - (b) Redis 30초 중단 → Fail-Closed `503` 즉시 반환, 미처리 `500` 에러 `0%`, P99 `< 100ms`, 재기동 10초 내 정상 복구 검증.
  - `load-test/scripts/chaos-3-sse-mass-abort.js`: SSE 1,000 동시 연결 수립 후 2초 시점 500개 강제 종료 → 5초 내 활성 연결 `~500` 감소, Full GC 후 힙 베이스라인 `+10%` 이내 회수, 이탈 500건 `CANCELLED` 기록 및 환불 오차 `0 micros` 검증.
  - `load-test/scripts/chaos-4-gray-failure-toxiproxy`:
    - (a) `mock-llm` `delay_ms=20000` Slow Call 폭주 시 CB가 `slowCallRateThreshold`로 5초 내 오픈되어 `mock-llm-backup`으로 폴백, 스레드 고갈 방지 검증.
    - (b) Toxiproxy로 TCP Blackhole(무응답 타임아웃), 패킷 지연(Latency+Jitter), TCP Reset 주입 시 스레드 풀 마비 없이 설정된 타임아웃 내 에러 격리 및 복구 검증.
- [ ] **T5-3. AWS 단기 실측 프로비저닝 스크립트 & Linux 커널 튜닝 전후 비교**
  - `infra/aws/`에 수동/AWS CLI 기반 단기 구축·배포·삭제 쉘 스크립트 작성:
    - `EC2-App` (`c7i.xlarge`), `EC2-Mock` (`c7i.large`), `EC2-LoadGen` (`c7i.xlarge`), `RDS MySQL 8.4` (`db.t4g.medium`, Single-AZ).
  - Linux 커널 튜닝 스크립트(`tune-kernel.sh`) 작성: `ulimit -n 65535`, `net.core.somaxconn=65535`, `net.ipv4.tcp_max_syn_backlog=65535`, `net.ipv4.ip_local_port_range="1024 65535"`, `net.ipv4.tcp_tw_reuse=1`, `net.core.netdev_max_backlog=16384`.
  - **튜닝 전(Default OS)** vs **튜닝 후(Tuned OS)** 동일 k6 고동시성(JSON Spike + SSE 5,000+ 연결) 실측 및 수치 기록.
- [ ] **T5-4. 최종 벤치마크 리포트(`BENCHMARK.md`), ADR 마감 및 AWS 리소스 즉시 삭제**
  - 루트 `BENCHMARK.md` 작성: Phase 1 → Phase 5 전 구간 누적 수치 비교표, 병목 원인 분석, Chaos 4종 및 Online DDL 통과 증빙, AWS 커널 튜닝 전후 실측 결과 정리.
  - `SPEC.md` 7절의 ADR-001~005를 실측 수치가 반영된 최종 버전으로 업데이트(또는 `docs/adr/`로 확정).
  - **비용 차단 체크:** AWS EC2 3대, RDS 인스턴스, EBS 볼륨, 탄력적 IP/NAT 등 모든 테스트 리소스 즉시 삭제 및 콘솔/CLI로 잔존 리소스 `0` 확인.
- [ ] **T5-5. 무중단 스키마 변경 (Online DDL / Expand-Contract)**
  - 50만 건 이상 데이터가 적재된 `usage_logs` 테이블에 k6 트래픽을 유지한 상태에서 Flyway `V3` 마이그레이션(`ALGORITHM=INPLACE, LOCK=NONE` 기반 컬럼 또는 인덱스 추가)을 적용한다.
  - 마이그레이션 전·중·후 P95/P99 지연 급증 및 테이블 락으로 인한 에러가 없음을 `phase-5-report.md`에 기록한다.

### Phase 5 Gate
1. **완료 조건 (Definition of Done)**
   - Chaos 테스트 4종(C-1, C-2a/2b, C-3, C-4a/4b) 모든 Acceptance Criteria 100% 통과(Slow Call 회색 장애 CB 오픈·폴백 및 Toxiproxy 네트워크 장애 격리·복구 포함).
   - 50만 건 이상 `usage_logs` 대상 무중단 스키마 변경(Flyway `V3`, `ALGORITHM=INPLACE, LOCK=NONE`) 중 테이블 락 에러 `0건` 및 P95/P99 지연 안정성 확인 완료.
   - AWS 격리 환경에서 커널 튜닝 전후 실측 완료 및 `BENCHMARK.md` 작성 완료.
   - **AWS 리소스 전면 삭제 확인 완료** (잔존 과금 요소 0건).
   - 전체 빌드·테스트 및 GitHub Actions CI 최종 통과, `git tag phase5` 생성.
2. **필수 기록 지표** (`BENCHMARK.md` & `load-test/results/phase-5-report.md`)
   - `TPS` (로컬 최종 vs AWS 튜닝 전/후) | `P50 / P95 / P99` & `TTFT P95` | `Error Rate` (정상 & Chaos 구간별)
   - `HikariCP` | `JVM Heap / GC` | `DB CPU / Lock` (RDS 기준) | `Kafka Lag`
   - Chaos 4종 통과 지표(CB 실패율·Slow Call 오픈 시간, Toxiproxy Blackhole/Latency+Jitter/Reset 타임아웃 격리·복구 시간, Fallback 유실 건수 `0`, SSE 힙 회수율, 환불 오차 `0 micros`)
   - Online DDL(`V3`) 지표: 마이그레이션 소요 시간, 적용 전·중·후 P95/P99 지연 비교, 테이블 락 대기 및 에러 건수(`0`)
3. **최종 프로젝트 완료 체크 (사용자 승인 필요)**
   - [ ] AWS 콘솔(EC2, RDS, VPC/EIP)에서 벤치마크용 리소스가 모두 완전히 삭제되었음을 직접 확인했는가?
   - [ ] `BENCHMARK.md`에 기록된 Phase 1~5 수치 변화가 각 아키텍처 의사결정(ADR-001~005)의 근거로 충분히 설명되는가?
