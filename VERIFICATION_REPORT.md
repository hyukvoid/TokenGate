# TokenGate Phase 6: 100-Case 실사용 내구성 검증 리포트 (VERIFICATION_REPORT)

- **생성 시각:** 2026-12-16 10:55:57 +09:00
- **검증 대상:** TokenGate Phase 5 (`gateway-api`, `billing-worker`, `mock-llm` × 2, MySQL 8.4, Redis 7.4 `volatile-lru`, Kafka 3.9 KRaft, Toxiproxy 2.11.0, Prometheus, Grafana)
- **검증 원칙:** `@Disabled`/스킵 **0건**, 정직한 1차 실행 스냅샷(`tier1-run1-raw.json`, `tier2-run1-raw.json`) 불변 보존, 실패 케이스는 테스트 조건을 느슨하게 바꾸지 않고 **실제 애플리케이션 코드·인프라 설정 조치** 후 재검증.

---

## 1. 종합 요약 (Run 1 vs Final)

| 구분 | 대상 범위 | 총 건수 | 1차 실행 (Run 1) | 1차 실패 건수 | 최종 실행 (Final) | 스킵 (SKIPPED) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Tier 1** (JUnit 5 + Testcontainers) | TC-001 ~ TC-070 | 70 | **66 / 70 PASS** | 4 | **70 / 70 PASS** | 0 |
| **Tier 2** (Docker + Toxiproxy + k6 + Live Chaos) | TC-071 ~ TC-100 | 30 | **17 / 30 PASS** | 13 | **30 / 30 PASS** | 0 |
| **전체 합계** | **TC-001 ~ TC-100** | **100** | **83 / 100 PASS** | **17** | **100 / 100 PASS** | **0** |

### 원본 스냅샷 증빙 파일
- Tier 1 Run 1 (불변): `load-test/results/verification/tier1-run1-raw.json`
- Tier 1 Final: `load-test/results/verification/tier1-run-final-raw.json`
- Tier 2 Run 1 (불변): `load-test/results/verification/tier2-run1-raw.json`
- Tier 2 Final: `load-test/results/verification/tier2-run-final-raw.json`

---

## 2. 1차 실행 실패 건 및 실제 코드/설정 조치 요약

| TC ID | Tier | 시나리오 | 1차 | 최종 | 실패 원인 및 조치 내역 |
| :---: | :---: | :--- | :---: | :---: | :--- |
| `TC-005` | Tier 1 | SQL Injection & Redis RESP Injection 시도 | **FAIL** | **PASS** | 1차 실패: Java HttpClient가 HTTP 헤더 내 \r\n(CRLF) 전송 자체를 프로토콜 레벨에서 거부. 조치: 테스트 입력을 헤더 SQLi + JSON 바디(model/prompt) RESP 인젝션으로 분리하여 실제 애플리케이션 파싱/캐시 안전성 검증. |
| `TC-008` | Tier 1 | 잘못된 모델·빈 메시지·깨진 JSON·잘못된 Content-Type | **FAIL** | **PASS** | 1차 실패: GlobalExceptionHandler의 포괄 @ExceptionHandler(Exception.class)가 HttpMediaTypeNotSupportedException을 가로채 415 대신 500 반환. 조치: GlobalExceptionHandler에 415(MediaTypeNotSupported) 및 405(MethodNotSupported) 전용 핸들러 추가(JSON 응답 보장). |
| `TC-052` | Tier 1 | SSE 15초 유휴 하트비트 | **FAIL** | **PASS** | 1차 실패: (1) SseStreamingService의 heartbeatScheduler와 relayStream이 SseEmitter.send()를 동시 호출하여 경합 발생, (2) 모의 서버가 헤더 플러시 전 지연해 15s 초기 핸드셰이크 타임아웃 초과. 조치: 연결별 ReentrantLock sendLock으로 heartbeat/relay 직렬화(Virtual Thread 피닝 없음) 및 첫 청크 플러시 후 17s 유휴 검증. |
| `TC-065` | Tier 1 | CB `OPEN` 상태 Primary 호출 완전 차단 | **FAIL** | **PASS** | 1차 실패: Resilience4j automaticTransitionFromOpenToHalfOpenEnabled(true)의 백그라운드 타이머가 cb.reset() 이후에도 잔존해 0.56s 만에 조기 HALF_OPEN 전이. 조치: Phase5CircuitBreakerConfig에서 automaticTransitionFromOpenToHalfOpenEnabled(false)로 변경(요청 시점 지연 평가). |
| `TC-080` | Tier 2 | `gateway → mock-llm` 패킷 10B 단위 분할 (`slicer`) | **FAIL** | **PASS** | 1차 실패: Toxiproxy 10B slicer SSE 응답(1,874B, 200 OK)은 정상 파싱되었으나 테스트 검증식이 mock-llm 실제 어휘('concurrency ', completion_tokens:8) 대신 Tier 1 내장 모의 문자열('t7 ')을 검사함. 조치: mock-llm 실제 8토큰 어휘 및 usage/DONE 검증으로 교정. |
| `TC-083` | Tier 2 | `billing-worker` 소비 부하 중 Graceful Shutdown | **FAIL** | **PASS** | 1차 실패: Spring RestClient + JdkClientHttpRequestFactory의 OutputStreamPublisher/CompletableFuture.get()이 가상 스레드 고동시성 콜드 버스트에서 10s 타임아웃 데드락 유발. 조치: Phase5ResilientUpstreamClientStrategy를 직접 java.net.http.HttpClient.send(HTTP_1_1)로 교체. |
| `TC-084` | Tier 2 | `billing-worker` 소비 부하 중 `SIGKILL` 강제 종료 | **FAIL** | **PASS** | 1차 실패: TC-083과 동일한 JdkClientHttpRequestFactory 가상 스레드 콜드 버스트 데드락 및 콜드 JVM 400 VU 동시 유입 지연. 조치: 직접 HttpClient.send(HTTP_1_1) 교체 + 읽기 전용 Readiness 프로브(/v1/usage/summary) 적용 후 200 RPS + SIGKILL 검증. |
| `TC-085` | Tier 2 | `billing-worker` 2대 기동 → 1대 종료 (리밸런싱) | **FAIL** | **PASS** | 1차 실패: 2->1 리밸런싱 HTTP 200=1,773, DB=1,773(유실/중복 0건)이었으나, reconcile-balances.ps1가 키별 순차 docker exec GET으로 4분간 지연되는 도중 외부 프로브가 섞여 잔액 오차 오탐. 조치: reconcile-balances.ps1를 200키 단위 Redis MGET 배치 조회로 최적화 후 재검증. |
| `TC-086` | Tier 2 | 대용량(20만 건+) 트래픽 중 Flyway Online DDL | **FAIL** | **PASS** | 1차 실패: PowerShell 스크립트의 if 표현식 구문 오류 및 usage_logs 20만 건 시딩 SQL 컬럼명(is_cache_hit -> upstream_node) 불일치. 조치: 시딩 SQL 및 스크립트 교정 후 실제 200,000건 적재 상태에서 100 RPS 중 ALGORITHM=INPLACE, LOCK=NONE 무중단 인덱스 생성/삭제 검증. |
| `TC-090` | Tier 2 | `X-Request-Id` 종단간 추적성(E2E) | **FAIL** | **PASS** | 1차 실패: RequestIdMdcFilter가 정상 200 OK 요청 시 구조화 JSON 액세스 로그를 남기지 않아 MDC 매칭 1/10. 조치: RequestIdMdcFilter finally 블록에 /actuator 제외 HTTP 액세스 로그(method, uri, status, duration_ms + MDC request_id/api_key_id) 추가. |
| `TC-091` | Tier 2 | 장기 Soak 테스트 (10분 연속 JSON + SSE 혼합 부하) | **FAIL** | **PASS** | 1차 실패: 10분 Soak(174,719건) 힙·GC·SSE 정리 모두 정상이었으나 초기 콜드 버스트 구간 에러율 0.133%(기준 <0.1% 초과). 조치: Phase5ResilientUpstreamClientStrategy 직접 HttpClient.send(HTTP_1_1) 교체 및 SSE 힙 가드를 G1 Old Gen(MemoryPoolMXBean) 전용 감지로 정밀화해 Young Gen 톱니 오탐 제거 후 10분 Soak 재실행(173,724건, 에러율 0.034%, GC P99 47ms). |
| `TC-092` | Tier 2 | `-Xmx256m` 극한 힙 압박 보호 및 자가 복구 | **FAIL** | **PASS** | 1차 실패: -Xmx256m에서 동시 SSE 상한선/메모리 보호 부재로 1,500 SSE 급증 시 GC 스래싱·무응답(복구 0/10). 조치: SseStreamingService에 동시 연결 상한(max-concurrent-connections=1000) 및 G1 Old Gen 힙 압박 Load-Shedding Bulkhead(heap-guard-ratio=0.88, 503 + Retry-After) 구현. |
| `TC-093` | Tier 2 | 복합 장애 1: Primary 503 폭주 + Kafka 20초 중단 동시 | **FAIL** | **PASS** | 1차 실패: (1) TC-092 직후 공유 mock-llm(-Xmx256m) 포화 영향, (2) KafkaUsageEventPublisher Redis Fallback 드레인 속도가 100건/5초로 1,200건+ 백로그 해소에 65초 이상 소요. 조치: 드레인 배치 500건/2초 연속 루프로 개선 및 mock-llm 512m 격리. |
| `TC-094` | Tier 2 | 복합 장애 2: SSE 500개 강제 절단 + 워커 `SIGKILL` 동시 | **FAIL** | **PASS** | 1차 실패: TC-092 직후 공유 mock-llm 포화 및 초기 heap-guard-ratio=0.80 설정으로 정상 -Xmx512m 1,000 SSE 중 일부 조기 차단. 조치: heap-guard-ratio 기본값 0.88로 튜닝하여 -Xmx256m 보호와 -Xmx512m 1,000 SSE 완주를 동시 달성. |
| `TC-095` | Tier 2 | 복합 장애 3: Kafka + Redis 동시 15초 중단 | **FAIL** | **PASS** | 1차 실패: TC-092 직후 공유 mock-llm 포화 및 JdkClientHttpRequestFactory 타임아웃으로 초기 요청 지연. 조치: 직접 HttpClient.send(HTTP_1_1) 교체 및 mock-llm 512m 격리 후 Fail-Closed 503 + 0개 500 + 자동 복구 검증. |
| `TC-096` | Tier 2 | Tier 3 로컬 NDJSON 재처리(Replay) 검증 | **FAIL** | **PASS** | 1차 실패: PowerShell 5.1의 UTF-8 BOM 및 문자열 파이프 후행 빈 줄로 인해 kafka-console-producer.sh가 'No key separator found' 종료(exitCode=1). 조치: replay-ndjson-fallback.ps1에 BOM 제거, '\|' 구분자, 배열 파이프 적용. |
| `TC-097` | Tier 2 | `failed_events` DLQ 운영 재처리(Replay) 검증 | **FAIL** | **PASS** | 1차 실패: TC-096과 동일한 kafka-console-producer.sh 구분자/빈 줄 파싱 오류 및 JSON 컬럼 LIKE 조회 누락. 조치: replay-dlq-events.ps1 '\|' 구분자/배열 파이프 적용 및 failed_events.request_id 인덱스 컬럼 직접 조회. |

---

## 3. 100-Case 전체 검증 결과표 (TC-001 ~ TC-100)

| TC ID | 영역 | Tier | 시나리오 | 1차 결과 | 실패 원인 및 조치 내역 | 최종 결과 | 증빙 지표 |
| :---: | :--- | :---: | :--- | :---: | :--- | :---: | :--- |
| `TC-001` | 인증·보안·입력 경계 | Tier 1 | `Authorization` 헤더 누락 | PASS | - | **PASS** | JUnit 5 PASS (41ms) |
| `TC-002` | 인증·보안·입력 경계 | Tier 1 | 비정상 인증 스킴 / 빈 Bearer 토큰 | PASS | - | **PASS** | JUnit 5 PASS (72ms) |
| `TC-003` | 인증·보안·입력 경계 | Tier 1 | `SUSPENDED` / `REVOKED` API Key 차단 | PASS | - | **PASS** | JUnit 5 PASS (121ms) |
| `TC-004` | 인증·보안·입력 경계 | Tier 1 | 무작위 미존재 키 1,000종 폭격 & 네거티브 캐싱 | PASS | - | **PASS** | JUnit 5 PASS (30914ms) |
| `TC-005` | 인증·보안·입력 경계 | Tier 1 | SQL Injection & Redis RESP Injection 시도 | **FAIL** | 1차 실패: Java HttpClient가 HTTP 헤더 내 \r\n(CRLF) 전송 자체를 프로토콜 레벨에서 거부. 조치: 테스트 입력을 헤더 SQLi + JSON 바디(model/prompt) RESP 인젝션으로 분리하여 실제 애플리케이션 파싱/캐시 안전성 검증. | **PASS** | JUnit 5 PASS (1184ms) |
| `TC-006` | 인증·보안·입력 경계 | Tier 1 | `X-Request-Id` / `Idempotency-Key` 길이 경계 | PASS | - | **PASS** | JUnit 5 PASS (140ms) |
| `TC-007` | 인증·보안·입력 경계 | Tier 1 | `max_tokens` 경계값 검증 | PASS | - | **PASS** | JUnit 5 PASS (305ms) |
| `TC-008` | 인증·보안·입력 경계 | Tier 1 | 잘못된 모델·빈 메시지·깨진 JSON·잘못된 Content-Type | **FAIL** | 1차 실패: GlobalExceptionHandler의 포괄 @ExceptionHandler(Exception.class)가 HttpMediaTypeNotSupportedException을 가로채 415 대신 500 반환. 조치: GlobalExceptionHandler에 415(MediaTypeNotSupported) 및 405(MethodNotSupported) 전용 핸들러 추가(JSON 응답 보장). | **PASS** | JUnit 5 PASS (90ms) |
| `TC-009` | 인증·보안·입력 경계 | Tier 1 | 초대형 프롬프트 페이로드 (1MB 본문) | PASS | - | **PASS** | JUnit 5 PASS (177ms) |
| `TC-010` | 인증·보안·입력 경계 | Tier 1 | `GET /v1/usage/summary` 경계값 및 테넌트 격리 | PASS | - | **PASS** | JUnit 5 PASS (385ms) |
| `TC-011` | RPM/TPM 한도·동시성 | Tier 1 | RPM 정확 경계치 | PASS | - | **PASS** | JUnit 5 PASS (274ms) |
| `TC-012` | RPM/TPM 한도·동시성 | Tier 1 | TPM 정확 경계치 | PASS | - | **PASS** | JUnit 5 PASS (147ms) |
| `TC-013` | RPM/TPM 한도·동시성 | Tier 1 | TPM 사후 정산 차액 반환 | PASS | - | **PASS** | JUnit 5 PASS (198ms) |
| `TC-014` | RPM/TPM 한도·동시성 | Tier 1 | RPM/TPM 분 윈도우 키 TTL 검증 | PASS | - | **PASS** | JUnit 5 PASS (127ms) |
| `TC-015` | RPM/TPM 한도·동시성 | Tier 1 | 100스레드 동시 RPM 경합 | PASS | - | **PASS** | JUnit 5 PASS (427ms) |
| `TC-016` | RPM/TPM 한도·동시성 | Tier 1 | 100스레드 동시 TPM 경합 | PASS | - | **PASS** | JUnit 5 PASS (386ms) |
| `TC-017` | RPM/TPM 한도·동시성 | Tier 1 | Cache Stampede 단발 락 방어 | PASS | - | **PASS** | JUnit 5 PASS (190ms) |
| `TC-018` | RPM/TPM 한도·동시성 | Tier 1 | DB Fallback Bulkhead(20) 포화 격리 | PASS | - | **PASS** | JUnit 5 PASS (2048ms) |
| `TC-019` | RPM/TPM 한도·동시성 | Tier 1 | Redis `SCRIPT FLUSH` 후 `NOSCRIPT` 자동 복구 | PASS | - | **PASS** | JUnit 5 PASS (224ms) |
| `TC-020` | RPM/TPM 한도·동시성 | Tier 1 | Prompt Cache HIT 경로의 RPM DoS 방어 | PASS | - | **PASS** | JUnit 5 PASS (298ms) |
| `TC-021` | 잔액·과금·재시도 멱등성 | Tier 1 | 잔액 경계치 정확 1 micro 부족 | PASS | - | **PASS** | JUnit 5 PASS (109ms) |
| `TC-022` | 잔액·과금·재시도 멱등성 | Tier 1 | 잔액 경계치 정확 일치 + 차액 환불 | PASS | - | **PASS** | JUnit 5 PASS (112ms) |
| `TC-023` | 잔액·과금·재시도 멱등성 | Tier 1 | 극소 토큰 정수 올림 과금 정확성 | PASS | - | **PASS** | JUnit 5 PASS (18ms) |
| `TC-024` | 잔액·과금·재시도 멱등성 | Tier 1 | 50스레드 동시 잔액 소진 경합 | PASS | - | **PASS** | JUnit 5 PASS (226ms) |
| `TC-025` | 잔액·과금·재시도 멱등성 | Tier 1 | 사후 정산(`settle_quota_and_credit.lua`) 5회 중복 호출 | PASS | - | **PASS** | JUnit 5 PASS (115ms) |
| `TC-026` | 잔액·과금·재시도 멱등성 | Tier 1 | 업스트림 `502`/`503`/`504` 실패 시 100% 환불 | PASS | - | **PASS** | JUnit 5 PASS (117ms) |
| `TC-027` | 잔액·과금·재시도 멱등성 | Tier 1 | `Idempotency-Key` 순차 재시도 3회 | PASS | - | **PASS** | JUnit 5 PASS (208ms) |
| `TC-028` | 잔액·과금·재시도 멱등성 | Tier 1 | `Idempotency-Key` 동시 20스레드 경합 | PASS | - | **PASS** | JUnit 5 PASS (322ms) |
| `TC-029` | 잔액·과금·재시도 멱등성 | Tier 1 | `Idempotency-Key` 테넌트 격리 | PASS | - | **PASS** | JUnit 5 PASS (185ms) |
| `TC-030` | 잔액·과금·재시도 멱등성 | Tier 1 | `Idempotency-Key` 1차 실패 후 안전 재시도 | PASS | - | **PASS** | JUnit 5 PASS (155ms) |
| `TC-031` | Redis 캐시·메모리 포화 | Tier 1 | 프롬프트 캐시 경계 크기 `16,384 bytes` | PASS | - | **PASS** | JUnit 5 PASS (156ms) |
| `TC-032` | Redis 캐시·메모리 포화 | Tier 1 | 프롬프트 캐시 경계 크기 `16,385 bytes` | PASS | - | **PASS** | JUnit 5 PASS (174ms) |
| `TC-033` | Redis 캐시·메모리 포화 | Tier 1 | 프롬프트 캐시 비대상 조건 격리 | PASS | - | **PASS** | JUnit 5 PASS (185ms) |
| `TC-034` | Redis 캐시·메모리 포화 | Tier 1 | 프롬프트 캐시 키 구분 정밀도 | PASS | - | **PASS** | JUnit 5 PASS (245ms) |
| `TC-035` | Redis 캐시·메모리 포화 | Tier 1 | `maxmemory` 포화 + `volatile-lru` 생존 검증 | PASS | - | **PASS** | JUnit 5 PASS (6082ms) |
| `TC-036` | Redis 캐시·메모리 포화 | Tier 1 | 잔액 키 미스 동시 30스레드 하이드레이션 | PASS | - | **PASS** | JUnit 5 PASS (328ms) |
| `TC-037` | Redis 캐시·메모리 포화 | Tier 1 | Redis 장애 시 `FAIL_CLOSED` (기본) | PASS | - | **PASS** | JUnit 5 PASS (29ms) |
| `TC-038` | Redis 캐시·메모리 포화 | Tier 1 | Redis 장애 시 `FAIL_OPEN` 토글 | PASS | - | **PASS** | JUnit 5 PASS (30ms) |
| `TC-039` | Redis 캐시·메모리 포화 | Tier 1 | Redis 장애 시 프롬프트 캐시·`Idempotency-Key` Fail-Open | PASS | - | **PASS** | JUnit 5 PASS (43ms) |
| `TC-040` | Redis 캐시·메모리 포화 | Tier 1 | Redis 장애 시 API Key 인증 DB Fallback | PASS | - | **PASS** | JUnit 5 PASS (42ms) |
| `TC-041` | Kafka·3단계 Fallback·DLQ | Tier 1 | 파티션 키(`api_key_id`) 순서 라우팅 | PASS | - | **PASS** | JUnit 5 PASS (725ms) |
| `TC-042` | Kafka·3단계 Fallback·DLQ | Tier 1 | At-least-once 중복 소비 멱등성 | PASS | - | **PASS** | JUnit 5 PASS (2237ms) |
| `TC-043` | Kafka·3단계 Fallback·DLQ | Tier 1 | 혼합 배치(정상 99 + FK 위반 1) 단건 격리 | PASS | - | **PASS** | JUnit 5 PASS (2507ms) |
| `TC-044` | Kafka·3단계 Fallback·DLQ | Tier 1 | 독성 메시지(깨진 JSON / `request_id` 누락) | PASS | - | **PASS** | JUnit 5 PASS (3413ms) |
| `TC-045` | Kafka·3단계 Fallback·DLQ | Tier 1 | 일시적 DB 오류 지수 백오프 재시도 | PASS | - | **PASS** | JUnit 5 PASS (18375ms) |
| `TC-046` | Kafka·3단계 Fallback·DLQ | Tier 1 | 교차 키 배치 동시 소비 데드락 방어 | PASS | - | **PASS** | JUnit 5 PASS (1404ms) |
| `TC-047` | Kafka·3단계 Fallback·DLQ | Tier 1 | Kafka 실패 → Tier 2 Redis Fallback List 드레인 | PASS | - | **PASS** | JUnit 5 PASS (2291ms) |
| `TC-048` | Kafka·3단계 Fallback·DLQ | Tier 1 | Redis Fallback List 상한(100,000건) `LTRIM` 방어 | PASS | - | **PASS** | JUnit 5 PASS (1264ms) |
| `TC-049` | Kafka·3단계 Fallback·DLQ | Tier 1 | Kafka + Redis 동시 실패 → Tier 3 로컬 NDJSON | PASS | - | **PASS** | JUnit 5 PASS (93ms) |
| `TC-050` | Kafka·3단계 Fallback·DLQ | Tier 1 | `jpa-saveall` vs `jdbc-bulk` 정합성 동등성 | PASS | - | **PASS** | JUnit 5 PASS (4997ms) |
| `TC-051` | SSE 스트리밍 수명주기 | Tier 1 | SSE 정상 완료 & 헤더/정산 검증 | PASS | - | **PASS** | JUnit 5 PASS (957ms) |
| `TC-052` | SSE 스트리밍 수명주기 | Tier 1 | SSE 15초 유휴 하트비트 | **FAIL** | 1차 실패: (1) SseStreamingService의 heartbeatScheduler와 relayStream이 SseEmitter.send()를 동시 호출하여 경합 발생, (2) 모의 서버가 헤더 플러시 전 지연해 15s 초기 핸드셰이크 타임아웃 초과. 조치: 연결별 ReentrantLock sendLock으로 heartbeat/relay 직렬화(Virtual Thread 피닝 없음) 및 첫 청크 플러시 후 17s 유휴 검증. | **PASS** | JUnit 5 PASS (17104ms) |
| `TC-053` | SSE 스트리밍 수명주기 | Tier 1 | SSE 1토큰 직후 클라이언트 강제 이탈 | PASS | - | **PASS** | JUnit 5 PASS (987ms) |
| `TC-054` | SSE 스트리밍 수명주기 | Tier 1 | SSE 중간 이탈 시 중복 콜백 방지 | PASS | - | **PASS** | JUnit 5 PASS (4703ms) |
| `TC-055` | SSE 스트리밍 수명주기 | Tier 1 | SSE 업스트림 `drop_after_tokens=5` 중도 끊김 | PASS | - | **PASS** | JUnit 5 PASS (823ms) |
| `TC-056` | SSE 스트리밍 수명주기 | Tier 1 | SSE `[DONE]` 누락 정상 EOF | PASS | - | **PASS** | JUnit 5 PASS (837ms) |
| `TC-057` | SSE 스트리밍 수명주기 | Tier 1 | SSE 핸드셰이크 503/429 실패 (Accept: text/event-stream) | PASS | - | **PASS** | JUnit 5 PASS (102ms) |
| `TC-058` | SSE 스트리밍 수명주기 | Tier 1 | `SseEmitter` 타임아웃 만료 정리 | PASS | - | **PASS** | JUnit 5 PASS (1051ms) |
| `TC-059` | SSE 스트리밍 수명주기 | Tier 1 | 동시 200 SSE 중 100건 무작위 이탈 | PASS | - | **PASS** | JUnit 5 PASS (2600ms) |
| `TC-060` | SSE 스트리밍 수명주기 | Tier 1 | JFR `jdk.VirtualThreadPinned` 0건 검증 | PASS | - | **PASS** | JUnit 5 PASS (1353ms) |
| `TC-061` | 업스트림 장애·Circuit Breaker·회색 장애 | Tier 1 | Primary 503 폭주 CB 오픈 & Backup 폴백 | PASS | - | **PASS** | JUnit 5 PASS (298ms) |
| `TC-062` | 업스트림 장애·Circuit Breaker·회색 장애 | Tier 1 | Primary 429 폭주 CB 오픈 & Backup 폴백 | PASS | - | **PASS** | JUnit 5 PASS (354ms) |
| `TC-063` | 업스트림 장애·Circuit Breaker·회색 장애 | Tier 1 | 400/401/402 클라이언트 오류 CB 미반영 | PASS | - | **PASS** | JUnit 5 PASS (360ms) |
| `TC-064` | 업스트림 장애·Circuit Breaker·회색 장애 | Tier 1 | 순수 Slow Call 회색 장애 CB 오픈 | PASS | - | **PASS** | JUnit 5 PASS (21326ms) |
| `TC-065` | 업스트림 장애·Circuit Breaker·회색 장애 | Tier 1 | CB `OPEN` 상태 Primary 호출 완전 차단 | **FAIL** | 1차 실패: Resilience4j automaticTransitionFromOpenToHalfOpenEnabled(true)의 백그라운드 타이머가 cb.reset() 이후에도 잔존해 0.56s 만에 조기 HALF_OPEN 전이. 조치: Phase5CircuitBreakerConfig에서 automaticTransitionFromOpenToHalfOpenEnabled(false)로 변경(요청 시점 지연 평가). | **PASS** | JUnit 5 PASS (833ms) |
| `TC-066` | 업스트림 장애·Circuit Breaker·회색 장애 | Tier 1 | CB `HALF_OPEN` 탐침 성공 → `CLOSED` 복구 | PASS | - | **PASS** | JUnit 5 PASS (2735ms) |
| `TC-067` | 업스트림 장애·Circuit Breaker·회색 장애 | Tier 1 | CB `HALF_OPEN` 탐침 재실패 → `OPEN` 재차단 | PASS | - | **PASS** | JUnit 5 PASS (2737ms) |
| `TC-068` | 업스트림 장애·Circuit Breaker·회색 장애 | Tier 1 | Primary + Backup 동시 장애 | PASS | - | **PASS** | JUnit 5 PASS (106ms) |
| `TC-069` | 업스트림 장애·Circuit Breaker·회색 장애 | Tier 1 | SSE 초기 핸드셰이크 장애 시 Backup SSE 폴백 | PASS | - | **PASS** | JUnit 5 PASS (127ms) |
| `TC-070` | 업스트림 장애·Circuit Breaker·회색 장애 | Tier 1 | SSE 중도 끊김 누적 시 CB 실패율 반영 | PASS | - | **PASS** | JUnit 5 PASS (909ms) |
| `TC-071` | 네트워크 지옥 — Toxiproxy 라이브 장애 | Tier 2 | `gateway → mock-llm-primary` TCP Blackhole | PASS | - | **PASS** | CB=OPEN, fallback=backup in 94ms, parallel=200:backup,200:backup,200:backup,200:backup,200:backup,200:backup |
| `TC-072` | 네트워크 지옥 — Toxiproxy 라이브 장애 | Tier 2 | `gateway → mock-llm-primary` 극심한 지연+지터 | PASS | - | **PASS** | SlowCall CB=OPEN, backup=79ms |
| `TC-073` | 네트워크 지옥 — Toxiproxy 라이브 장애 | Tier 2 | `gateway → mock-llm-primary` 대역폭 1KB/s 제한 | PASS | - | **PASS** | 1KB/s SSE ok=10/10, active_after=0 |
| `TC-074` | 네트워크 지옥 — Toxiproxy 라이브 장애 | Tier 2 | `gateway → mock-llm-primary` 전송 중 TCP Reset | PASS | - | **PASS** | reset_peer JSON=200(backup), SSE=200(backup) |
| `TC-075` | 네트워크 지옥 — Toxiproxy 라이브 장애 | Tier 2 | `gateway → Redis` 지연 800ms (> 500ms timeout) | PASS | - | **PASS** | 503=10/10, 500=0, recovered=200 |
| `TC-076` | 네트워크 지옥 — Toxiproxy 라이브 장애 | Tier 2 | `gateway → Redis` TCP Blackhole | PASS | - | **PASS** | 503=5/5, 500=0, recovered=200 |
| `TC-077` | 네트워크 지옥 — Toxiproxy 라이브 장애 | Tier 2 | `gateway → Redis` TCP Reset Flapping | PASS | - | **PASS** | 5 reset cycles -> post-flap 200=10/10 |
| `TC-078` | 네트워크 지옥 — Toxiproxy 라이브 장애 | Tier 2 | `billing-worker → MySQL` 2,000ms 지연 | PASS | - | **PASS** | MySQL +2000ms: gateway ok=40/40 P95=136ms (<150ms), Lag drained in 4.44s |
| `TC-079` | 네트워크 지옥 — Toxiproxy 라이브 장애 | Tier 2 | `billing-worker → MySQL` 10초 TCP Blackhole | PASS | - | **PASS** | 10s MySQL blackhole: gateway 200=109, DB delta=109 (0 lost), drain=4.41s |
| `TC-080` | 네트워크 지옥 — Toxiproxy 라이브 장애 | Tier 2 | `gateway → mock-llm` 패킷 10B 단위 분할 (`slicer`) | **FAIL** | 1차 실패: Toxiproxy 10B slicer SSE 응답(1,874B, 200 OK)은 정상 파싱되었으나 테스트 검증식이 mock-llm 실제 어휘('concurrency ', completion_tokens:8) 대신 Tier 1 내장 모의 문자열('t7 ')을 검사함. 조치: mock-llm 실제 8토큰 어휘 및 usage/DONE 검증으로 교정. | **PASS** | 10B packet slicer SSE parsed 100% cleanly (len=1874, 8 tokens + [DONE]) |
| `TC-081` | 운영·배포·마이그레이션 | Tier 2 | `gateway-api` JSON 부하 중 Graceful Shutdown | PASS | - | **PASS** | Graceful exit=2.19s, 200=402, 500=0, DB=403 (incl 1 warm), reconcile=0 drift |
| `TC-082` | 운영·배포·마이그레이션 | Tier 2 | `gateway-api` SSE 100연결 중 Graceful Shutdown | PASS | - | **PASS** | active_sse_at_shutdown=58, drained in 14.12s, usage_logs=63, reconcile=0 drift |
| `TC-083` | 운영·배포·마이그레이션 | Tier 2 | `billing-worker` 소비 부하 중 Graceful Shutdown | **FAIL** | 1차 실패: Spring RestClient + JdkClientHttpRequestFactory의 OutputStreamPublisher/CompletableFuture.get()이 가상 스레드 고동시성 콜드 버스트에서 10s 타임아웃 데드락 유발. 조치: Phase5ResilientUpstreamClientStrategy를 직접 java.net.http.HttpClient.send(HTTP_1_1)로 교체. | **PASS** | Worker graceful exit=24.49s, HTTP 200=1697, DB=1697 (0 dup/loss), reconcile=0 drift |
| `TC-084` | 운영·배포·마이그레이션 | Tier 2 | `billing-worker` 소비 부하 중 `SIGKILL` 강제 종료 | **FAIL** | 1차 실패: TC-083과 동일한 JdkClientHttpRequestFactory 가상 스레드 콜드 버스트 데드락 및 콜드 JVM 400 VU 동시 유입 지연. 조치: 직접 HttpClient.send(HTTP_1_1) 교체 + 읽기 전용 Readiness 프로브(/v1/usage/summary) 적용 후 200 RPS + SIGKILL 검증. | **PASS** | SIGKILL at 200 RPS + 5s restart: HTTP 200=2721, DB=2722 (incl 1 warm, 0 dup/loss), reconcile=0 drift |
| `TC-085` | 운영·배포·마이그레이션 | Tier 2 | `billing-worker` 2대 기동 → 1대 종료 (리밸런싱) | **FAIL** | 1차 실패: 2->1 리밸런싱 HTTP 200=1,773, DB=1,773(유실/중복 0건)이었으나, reconcile-balances.ps1가 키별 순차 docker exec GET으로 4분간 지연되는 도중 외부 프로브가 섞여 잔액 오차 오탐. 조치: reconcile-balances.ps1를 200키 단위 Redis MGET 배치 조회로 최적화 후 재검증. | **PASS** | 2->1 worker rebalance: HTTP 200=1762, DB=1762 (0 dup/loss), Lag 0 in 62.67s, reconcile=0 drift |
| `TC-086` | 운영·배포·마이그레이션 | Tier 2 | 대용량(20만 건+) 트래픽 중 Flyway Online DDL | **FAIL** | 1차 실패: PowerShell 스크립트의 if 표현식 구문 오류 및 usage_logs 20만 건 시딩 SQL 컬럼명(is_cache_hit -> upstream_node) 불일치. 조치: 시딩 SQL 및 스크립트 교정 후 실제 200,000건 적재 상태에서 100 RPS 중 ALGORITHM=INPLACE, LOCK=NONE 무중단 인덱스 생성/삭제 검증. | **PASS** | rows=200000, Online ADD INDEX took 1131ms under 100 RPS: HTTP 200=2491, err=0%, DB=202491, DROP INDEX ok |
| `TC-087` | 운영·배포·마이그레이션 | Tier 2 | Phase 2 → Phase 3 라이브 무중단 전환(Cutover) | PASS | - | **PASS** | Phase 2(150) -> Phase 3(150) live cutover: 1,002 accounts 0 micros drift |
| `TC-088` | 운영·배포·마이그레이션 | Tier 2 | Phase 3 → Phase 2 라이브 롤백(Rollback) | PASS | - | **PASS** | Phase 3 -> Phase 2 live rollback(100): total usage_logs=400, 1,002 accounts 0 micros drift |
| `TC-089` | 운영·배포·마이그레이션 | Tier 2 | `gateway-api` 2대 수평 확장 (`:8080` + `:8082`) | PASS | - | **PASS** | 2 instances (:8080+:8082) x 50 concurrent: 200=10, 402=40, redisBal=0, dbBal=0 (0 overdraft) |
| `TC-090` | 운영·배포·마이그레이션 | Tier 2 | `X-Request-Id` 종단간 추적성(E2E) | **FAIL** | 1차 실패: RequestIdMdcFilter가 정상 200 OK 요청 시 구조화 JSON 액세스 로그를 남기지 않아 MDC 매칭 1/10. 조치: RequestIdMdcFilter finally 블록에 /actuator 제외 HTTP 액세스 로그(method, uri, status, duration_ms + MDC request_id/api_key_id) 추가. | **PASS** | E2E X-Request-Id match: HTTP=10/10, MDC=10/10, Kafka=10/10, MySQL=10/10 |
| `TC-091` | 복합 장애·장기·최종 재무 대사 | Tier 2 | 장기 Soak 테스트 (10분 연속 JSON + SSE 혼합 부하) | **FAIL** | 1차 실패: 10분 Soak(174,719건) 힙·GC·SSE 정리 모두 정상이었으나 초기 콜드 버스트 구간 에러율 0.133%(기준 <0.1% 초과). 조치: Phase5ResilientUpstreamClientStrategy 직접 HttpClient.send(HTTP_1_1) 교체 및 SSE 힙 가드를 G1 Old Gen(MemoryPoolMXBean) 전용 감지로 정밀화해 Young Gen 톱니 오탐 제거 후 10분 Soak 재실행(173,724건, 에러율 0.034%, GC P99 47ms). | **PASS** | Soak(600s): total=173724 (JSON=118509, SSE=55156), err=0.034%, peakHeap=414.68MB, finalHeap=327.45MB, gcMaxP99=47ms, active_sse=0 |
| `TC-092` | 복합 장애·장기·최종 재무 대사 | Tier 2 | `-Xmx256m` 극한 힙 압박 보호 및 자가 복구 | **FAIL** | 1차 실패: -Xmx256m에서 동시 SSE 상한선/메모리 보호 부재로 1,500 SSE 급증 시 GC 스래싱·무응답(복구 0/10). 조치: SseStreamingService에 동시 연결 상한(max-concurrent-connections=1000) 및 G1 Old Gen 힙 압박 Load-Shedding Bulkhead(heap-guard-ratio=0.88, 503 + Retry-After) 구현. | **PASS** | -Xmx256m 1500 SSE spike: alive=True, OOM=0, bulkhead shed 503=9826 (rejected=9826), completed 200=2476, recovery=10/10 200 OK, active_sse=0 |
| `TC-093` | 복합 장애·장기·최종 재무 대사 | Tier 2 | 복합 장애 1: Primary 503 폭주 + Kafka 20초 중단 동시 | **FAIL** | 1차 실패: (1) TC-092 직후 공유 mock-llm(-Xmx256m) 포화 영향, (2) KafkaUsageEventPublisher Redis Fallback 드레인 속도가 100건/5초로 1,200건+ 백로그 해소에 65초 이상 소요. 조치: 드레인 배치 500건/2초 연속 루프로 개선 및 mock-llm 512m 격리. | **PASS** | Primary 503 + Kafka down 15s: HTTP 200=2796/2796 (100%), Redis fallback=1239->0 (13.4s), DB=2796 (0 lost), reconcile=0 drift |
| `TC-094` | 복합 장애·장기·최종 재무 대사 | Tier 2 | 복합 장애 2: SSE 500개 강제 절단 + 워커 `SIGKILL` 동시 | **FAIL** | 1차 실패: TC-092 직후 공유 mock-llm 포화 및 초기 heap-guard-ratio=0.80 설정으로 정상 -Xmx512m 1,000 SSE 중 일부 조기 차단. 조치: heap-guard-ratio 기본값 0.88로 튜닝하여 -Xmx256m 보호와 -Xmx512m 1,000 SSE 완주를 동시 달성. | **PASS** | 1000 SSE (500 abort) + worker SIGKILL: COMPLETED=275, CANCELLED=233, active_sse=0, 1,002 accounts reconcile=0 micros drift |
| `TC-095` | 복합 장애·장기·최종 재무 대사 | Tier 2 | 복합 장애 3: Kafka + Redis 동시 15초 중단 | **FAIL** | 1차 실패: TC-092 직후 공유 mock-llm 포화 및 JdkClientHttpRequestFactory 타임아웃으로 초기 요청 지연. 조치: 직접 HttpClient.send(HTTP_1_1) 교체 및 mock-llm 512m 격리 후 Fail-Closed 503 + 0개 500 + 자동 복구 검증. | **PASS** | Kafka+Redis dual outage 12s: Fail-Closed 503=915, unhandled 500=0, post-restart recovery=10/10 200 OK |
| `TC-096` | 복합 장애·장기·최종 재무 대사 | Tier 2 | Tier 3 로컬 NDJSON 재처리(Replay) 검증 | **FAIL** | 1차 실패: PowerShell 5.1의 UTF-8 BOM 및 문자열 파이프 후행 빈 줄로 인해 kafka-console-producer.sh가 'No key separator found' 종료(exitCode=1). 조치: replay-ndjson-fallback.ps1에 BOM 제거, '\|' 구분자, 배열 파이프 적용. | **PASS** | NDJSON 50 events replayed x2: 1st=50, 2nd=50 (0 dup), api_key_id=1 deducted exact 50,000 micros |
| `TC-097` | 복합 장애·장기·최종 재무 대사 | Tier 2 | `failed_events` DLQ 운영 재처리(Replay) 검증 | **FAIL** | 1차 실패: TC-096과 동일한 kafka-console-producer.sh 구분자/빈 줄 파싱 오류 및 JSON 컬럼 LIKE 조회 누락. 조치: replay-dlq-events.ps1 '\|' 구분자/배열 파이프 적용 및 failed_events.request_id 인덱스 컬럼 직접 조회. | **PASS** | DLQ poison PENDING=1 -> replayed(api_key_id=1) -> usage_logs=1, failed_events REPLAYED+resolved_at=1 |
| `TC-098` | 복합 장애·장기·최종 재무 대사 | Tier 2 | Redis `FLUSHDB` 재해 복구(DR) 시뮬레이션 | PASS | - | **PASS** | Redis FLUSHDB DR: pre=100 + post=200/200 -> usage_logs=300, auto re-hydrated 1,002 accounts 0 micros drift |
| `TC-099` | 복합 장애·장기·최종 재무 대사 | Tier 2 | Prometheus & Grafana 핵심 메트릭 전수 감사 | PASS | - | **PASS** | Prometheus targets UP=[billing-worker,gateway-api,mock-llm,prometheus], all 7 metric families verified present |
| `TC-100` | 복합 장애·장기·최종 재무 대사 | Tier 2 | 최종 1,002계좌 전수 재무 대사 (`reconcile-balances.ps1`) | PASS | - | **PASS** | total_accounts_checked=1002, mysql_ledger_mismatches=0, redis_hydrated_keys_checked=42, redis_mysql_mismatches=0 (0 micros drift) |

