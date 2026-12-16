# Phase 6: TokenGate 100-Case 실사용 내구성 검증 계획서 (`VERIFICATION_PLAN.md`)

> **목적:** Phase 1~5에서 구축한 `TokenGate`(Java 25 · Spring Boot 4.2 · MySQL 8.4 · Redis 7.4 · Kafka 3.9 KRaft · Resilience4j 2.3)가 실사용 악조건(입력 공격, 극한 동시성, Redis 메모리 포화, 네트워크 블랙홀/지터/리셋, Slow Call 회색 장애, 배포 중 `SIGTERM`/`SIGKILL`, 트래픽 중 Online DDL, 복합 장애)을 실제로 견디는지 **100개 시나리오(`TC-001` ~ `TC-100`)**로 검증한다.
> **기준 문서:** [SPEC.md](./SPEC.md), [TASK.md](./TASK.md), [BENCHMARK.md](./BENCHMARK.md)

---

## 1. 2-Tier 실행 아키텍처

| Tier | 범위 | 건수 | 실행 도구 및 환경 | 목적 |
| :---: | :---: | :---: | :--- | :--- |
| **Tier 1** | `TC-001` ~ `TC-070` | **70건** | JUnit 5 + Singleton Testcontainers (`mysql:8.4`, `redis:7.4-alpine`, `apache/kafka-native:3.8.0`) + Embedded Mock HTTP/SSE Upstreams | 결정론적 기능·경계값·동시성·정합성·Lua·캐시·DLQ·SSE·Circuit Breaker 자동 회귀 스위트 (CI 통합 가능) |
| **Tier 2** | `TC-071` ~ `TC-100` | **30건** | 실제 Docker Compose + **`ghcr.io/shopify/toxiproxy`** + `grafana/k6` + PowerShell 라이브 오케스트레이터 (`SIGTERM`/`SIGKILL`, Online DDL, 다중 인스턴스, Soak, 1,002계좌 대사) | OS 소켓·네트워크 계층 장애·프로세스 시그널·장기 메모리 누수·복합 장애 실전 검증 |

### Tier 1 테스트 클래스 배치 설계 (승인 후 구현)
- `gateway-api/src/test/java/com/tokengate/gateway/verification/`:
  - `AuthSecurityBoundaryVerificationTest.java` (`TC-001` ~ `TC-010`)
  - `QuotaConcurrencyVerificationTest.java` (`TC-011` ~ `TC-020`)
  - `BillingIdempotencyVerificationTest.java` (`TC-021` ~ `TC-030`)
  - `RedisCacheEvictionVerificationTest.java` (`TC-031` ~ `TC-040`)
  - `KafkaFallbackVerificationTest.java` (`TC-041`, `TC-047` ~ `TC-049`)
  - `SseLifecycleVerificationTest.java` (`TC-051` ~ `TC-060`)
  - `CircuitBreakerGrayFailureVerificationTest.java` (`TC-061` ~ `TC-070`)
- `billing-worker/src/test/java/com/tokengate/billing/verification/`:
  - `WorkerIdempotencyDlqVerificationTest.java` (`TC-042` ~ `TC-046`, `TC-050`)

### Tier 2 라이브 검증 인프라 및 스크립트 배치 설계 (승인 후 구현)
- `docker-compose.yml` 확장 (`--profile chaos` 또는 기본 추가): `ghcr.io/shopify/toxiproxy:2.11.0` (`:8474` Admin API + 프록시 포트 `:18090` → `mock-llm`, `:16379` → `redis`, `:13306` → `mysql`).
- `scripts/verification/`:
  - `run-tier2-network-hell.ps1` (`TC-071` ~ `TC-080`)
  - `run-tier2-ops-deploy.ps1` (`TC-081` ~ `TC-090`)
  - `run-tier2-compound-soak.ps1` (`TC-091` ~ `TC-100`)
  - `generate-verification-report.ps1`: Tier 1 JUnit XML + Tier 2 JSON 결과 파일을 파싱해 `VERIFICATION_REPORT.md`를 자동 생성.

---

## 2. 정직한 실패 기록 원칙 & 자동 리포트 생성 구조

> **핵심 원칙 (No Silent Masking):**
> 1. **1차 실행(Initial Run)**에서 깨지는 케이스(`FAIL`)는 테스트 조건을 느슨하게 바꾸거나 숨기지 않는다.
> 2. 모든 1차 실행 원본 결과는 `load-test/results/verification/run1-raw.json`에 불변(Immutable) 스냅샷으로 보존한다.
> 3. 1차에서 `FAIL`이 발생하면 **애플리케이션 코드 또는 인프라 설정을 실제로 수정**한 뒤 2차(최종) 실행(`run-final-raw.json`)을 수행하고, 두 스냅샷을 병합하여 루트 **`VERIFICATION_REPORT.md`**를 자동 생성한다.

### `VERIFICATION_REPORT.md` 자동 생성 테이블 규격
```markdown
| TC ID | 영역 | Tier | 시나리오 요약 | 1차 결과 | 실패 원인 및 코드/설정 조치 내역 | 최종 결과 | 증빙 지표 |
| :---: | :--- | :---: | :--- | :---: | :--- | :---: | :--- |
| `TC-064` | CB/회색장애 | T1 | 20초 Slow Call CB 오픈 | `FAIL` | (예시) ReadTimeout 15s < 20s로 타임아웃 분류 → 설정 조정 | `PASS` | `OPEN in 3.2s` |
```

### 1차 실행 전 파악된 사전 보강 필요 항목 (구현 단계에서 검증)
- `gateway-api`, `billing-worker`의 `application.yml`에 `server.shutdown: graceful` 및 `spring.lifecycle.timeout-per-shutdown-phase: 30s` 명시 여부 (`TC-081` ~ `TC-083`).
- `SseStreamingService`의 `@PreDestroy` 시 활성 SSE 커넥션에 대한 Graceful drain / `CANCELLED` 부분 정산 처리 (`TC-082`).
- `UsageDlqConsumer` / `failed_events` 재처리(`REPLAYED`) 및 NDJSON 재주입 유틸리티 스크립트 (`TC-096`, `TC-097`).

---

## 3. 100-Case 검증 매트릭스 (`TC-001` ~ `TC-100`)

### 영역 1. 인증·보안·입력 경계 (`TC-001` ~ `TC-010`) — Tier 1
| ID | 시나리오 | 주입 조건 | 통과 기준 (Pass Criteria) |
| :---: | :--- | :--- | :--- |
| `TC-001` | `Authorization` 헤더 누락 | 헤더 없이 `POST /v1/chat/completions` 호출 | `401`, `error.code=INVALID_API_KEY`, `X-Request-Id` 응답 헤더 존재 |
| `TC-002` | 비정상 인증 스킴 / 빈 Bearer 토큰 | `Basic dGVzdA==`, `Bearer `, `Bearer` 전송 | 전건 `401 INVALID_API_KEY` |
| `TC-003` | `SUSPENDED` / `REVOKED` API Key 차단 | DB 상태를 `SUSPENDED`, `REVOKED`로 변경 후 호출 | 전건 `401`, 캐시 적재 시에도 비활성 키 차단 |
| `TC-004` | 무작위 미존재 키 1,000종 폭격 & 네거티브 캐싱 | 미등록 키 1,000건 + 동일 미등록 키 50회 반복 호출 | 전건 `401`, 동일 미등록 키 재호출 시 Redis `__NULL__`(TTL 30s) 히트로 MySQL 재조회 `0`회 |
| `TC-005` | SQL Injection & Redis RESP Injection 시도 | 키·헤더·`model`에 `' OR 1=1 --`, `\r\nFLUSHALL\r\n` 주입 | `400`/`401` 안전 차단, `api_keys` 1,002건 및 Redis 기존 키 100% 보존 |
| `TC-006` | `X-Request-Id` / `Idempotency-Key` 길이 경계 | 65자 `X-Request-Id`, 129자 `Idempotency-Key` 전송 | `X-Request-Id`는 새 UUIDv7 발급(<=64자), 129자 `Idempotency-Key`는 `400 INVALID_REQUEST` |
| `TC-007` | `max_tokens` 경계값 검증 | `max_tokens` = `-1`, `0`, `1`, `4096`, `4097` | `-1`/`0`/`4097` → `400`, `1`/`4096` → `200 OK` |
| `TC-008` | 잘못된 모델·빈 메시지·깨진 JSON·잘못된 Content-Type | 미지원 `model`, `messages: []`, `{bad-json`, `text/plain` | `400`/`415` 반환, 응답 본문에 Java 스택 트레이스 미포함 |
| `TC-009` | 초대형 프롬프트 페이로드 (1MB 본문) | 1MB `content` 전송 (토큰 추정 > 25만) | OOM·스레드 블로킹 없이 `429`(TPM 초과) 또는 `402`/`413` 안전 거절 |
| `TC-010` | `GET /v1/usage/summary` 경계값 및 테넌트 격리 | `to < from`, 32일 범위, 타인 키 데이터 혼재 시 조회 | 잘못된 기간 `400`, 정상 조회 시 본인 `api_key_id` 집계만 정확 반환 |

### 영역 2. RPM/TPM 한도·동시성 (`TC-011` ~ `TC-020`) — Tier 1
| ID | 시나리오 | 주입 조건 | 통과 기준 (Pass Criteria) |
| :---: | :--- | :--- | :--- |
| `TC-011` | RPM 정확 경계치 | `rpm_limit=5` 키로 6회 연속 호출 | 1~5회 `200 OK`, 6회 `429 RATE_LIMIT_EXCEEDED` + `Retry-After >= 1` |
| `TC-012` | TPM 정확 경계치 | `tpm_limit=1000` 키로 예약 토큰 합계 > 1,000 요청 | 한도 내 `200 OK`, 초과 요청 `429 RATE_LIMIT_EXCEEDED` |
| `TC-013` | TPM 사후 정산 차액 반환 | `tpm_limit=600`, `max_tokens=500` 예약 후 실제 `completion=50` 반환 | 미사용 450 토큰 즉시 환원되어 직후 `max_tokens=400` 요청 `200 OK` 통과 |
| `TC-014` | RPM/TPM 분 윈도우 키 TTL 검증 | 예약 직후 `tg:rl:rpm:*`, `tg:rl:tpm:*` 키 TTL 검사 | `0 < TTL <= 120s`, 키 네이밍에 `epoch_min` 포함 |
| `TC-015` | 100스레드 동시 RPM 경합 | `rpm_limit=20` 키에 100스레드 동시 발사 | 정확히 `20`건 `200 OK`, `80`건 `429` (초과 통과 `0`건) |
| `TC-016` | 100스레드 동시 TPM 경합 | `tpm_limit=1000` 키에 예약 100토큰 요청 100스레드 동시 발사 | 정확히 `10`건 `200 OK`, `90`건 `429` (TPM 1토큰 초과도 불가) |
| `TC-017` | Cache Stampede 단발 락 방어 | `tg:apikey:meta:{hash}` 삭제 후 동일 키 50스레드 동시 인증 | 전원 `200 OK`, DB 조회 횟수가 단발 락(`SET NX PX 3000`)으로 소수(<= 3회) 억제 |
| `TC-018` | DB Fallback Bulkhead(20) 포화 격리 | Redis 중단 + 느린 DB 조회(1s) 상태에서 동시 40요청 | Bulkhead 20 초과분이 500ms 내 `503`으로 즉시 격리, 데드락/스레드 고갈 `0`건 |
| `TC-019` | Redis `SCRIPT FLUSH` 후 `NOSCRIPT` 자동 복구 | 정상 요청 후 `redis-cli SCRIPT FLUSH` 실행 → 즉시 재요청 | Spring Data Redis 자동 재적재로 `200 OK` (`0%` 에러) |
| `TC-020` | Prompt Cache HIT 경로의 RPM DoS 방어 | `rpm_limit=5` 키로 동일 `temperature=0` 요청 10회 호출 | 1~5회 `200`(1 MISS + 4 HIT), 6~10회 `429` 차단 |

### 영역 3. 잔액·과금·재시도 멱등성 (`TC-021` ~ `TC-030`) — Tier 1
| ID | 시나리오 | 주입 조건 | 통과 기준 (Pass Criteria) |
| :---: | :--- | :--- | :--- |
| `TC-021` | 잔액 경계치 정확 1 micro 부족 | `credit_balance_micros = reserved_cost - 1` | `402 INSUFFICIENT_CREDIT`, 잔액 변동 `0` |
| `TC-022` | 잔액 경계치 정확 일치 + 차액 환불 | `credit = reserved_cost`, 실제 토큰 < `max_tokens` | `200 OK`, 잔액 `= reserved_cost - actual_cost` (`0 micros` 오차) |
| `TC-023` | 극소 토큰 정수 올림 과금 정확성 | `prompt=1, completion=1` (`gpt-4o-mini-mock`, `gpt-4o-mock`) | `input_cost >= 1`, `output_cost >= 1`, 부동소수점 오차 `0` |
| `TC-024` | 50스레드 동시 잔액 소진 경합 | 정확히 10회분 예산에 50스레드 동시 요청 | `10`건 `200 OK`, `40`건 `402`, 최종 잔액 정확히 `0 micros` (음수 0건) |
| `TC-025` | 사후 정산(`settle_quota_and_credit.lua`) 5회 중복 호출 | 동일 `request_id`로 `settle()` 5회 연속 호출 | 1회차만 `applied=true`, 2~5회차 `applied=false`, 이중 환불 `0`건 |
| `TC-026` | 업스트림 `502`/`503`/`504` 실패 시 100% 환불 | 업스트림 에러/타임아웃 강제 발생 | 예약된 잔액 및 TPM 100% 원복 (`credit_after == credit_before`) |
| `TC-027` | `Idempotency-Key` 순차 재시도 3회 | 동일 `Idempotency-Key`로 3회 연속 요청 | 업스트림 호출 `1`회, 2·3회차 `X-Idempotency-Replayed: true`, 과금/Kafka 이벤트 `1`건 |
| `TC-028` | `Idempotency-Key` 동시 20스레드 경합 | 업스트림 200ms 지연 + 동일 `Idempotency-Key` 20스레드 동시 발사 | `1`건 `200 OK`, `19`건 `409 IDEMPOTENCY_CONFLICT`, 업스트림 호출 `1`회 |
| `TC-029` | `Idempotency-Key` 테넌트 격리 | API Key A와 B가 동일 `Idempotency-Key` 문자열 전송 | 둘 다 독립 실행(`200 OK`, `X-Idempotency-Replayed` 미포함), 업스트림 `2`회 |
| `TC-030` | `Idempotency-Key` 1차 실패 후 안전 재시도 | 1회차 업스트림 `503` 실패 → 2회차 정상 업스트림 재시도 | 1회차 실패 시 `__IN_PROGRESS__` 즉시 삭제, 2회차 `200 OK` 정상 성공 |

### 영역 4. Redis 캐시·메모리 포화 (`TC-031` ~ `TC-040`) — Tier 1
| ID | 시나리오 | 주입 조건 | 통과 기준 (Pass Criteria) |
| :---: | :--- | :--- | :--- |
| `TC-031` | 프롬프트 캐시 경계 크기 **`16,384 bytes`** | 직렬화 JSON 정확히 `16,384B` 응답 (`temperature=0`) | Redis 저장 성공, 2회차 `X-Cache-Status: HIT`, 업스트림 `1`회 |
| `TC-032` | 프롬프트 캐시 경계 크기 **`16,385 bytes`** | 직렬화 JSON `16,385B` 응답 (`temperature=0`) | 저장 스킵(`oversize_total +1`), 2회차 `X-Cache-Status: MISS`, 업스트림 `2`회 |
| `TC-033` | 프롬프트 캐시 비대상 조건 격리 | `temperature=0.0001`, `temperature=0.7`, `stream=true` | 전건 `X-Cache-Status: BYPASS`, 캐시 미적재 |
| `TC-034` | 프롬프트 캐시 키 구분 정밀도 | `model` / `max_tokens` / `messages` 1자 변경 | 매 변경마다 독립 키로 `MISS`, 오히트(Cross-prompt collision) `0`건 |
| `TC-035` | `maxmemory` 포화 + `volatile-lru` 생존 검증 | 공용 Singleton Redis 오염 방지를 위한 **전용 `maxmemory 16mb` (`volatile-lru`) 독립 Redis 컨테이너**에 TTL 있는 프롬프트 캐시 2,000건 주입 | `evicted_keys > 0` 발생, **TTL 없는 `tg:apikey:credit:*` 및 `tg:fallback:usage_events` 100% 생존** |
| `TC-036` | 잔액 키 미스 동시 30스레드 하이드레이션 | `DEL tg:apikey:credit:{id}` 직후 30스레드 동시 요청 | `SET NX` 단발 락으로 초기 잔액 오염 0건, 총 차감액 정확 일치 |
| `TC-037` | Redis 장애 시 `FAIL_CLOSED` (기본) | Redis 중단/타임아웃 상태에서 요청 | 즉시 `503 SERVICE_UNAVAILABLE` + `Retry-After: 5`, 미처리 `500` `0`건 |
| `TC-038` | Redis 장애 시 `FAIL_OPEN` 토글 | `rate-limit-fail-policy=FAIL_OPEN` + Redis 중단 | 한도/잔액 우회 후 업스트림 정상 `200 OK` 반환 |
| `TC-039` | Redis 장애 시 프롬프트 캐시·`Idempotency-Key` Fail-Open | Redis 중단 상태에서 `temperature=0` + `Idempotency-Key` 요청 | 캐시/멱등성 조회 예외로 `500` 크래시 없이 정책대로 처리 |
| `TC-040` | Redis 장애 시 API Key 인증 DB Fallback | Redis 중단 상태에서 등록 키 / 미등록 키 요청 | `RedisApiKeyAuthStrategy`가 MySQL 폴백으로 등록 키 인증 성공, 미등록 키 `401` |

### 영역 5. Kafka·3단계 Fallback·DLQ (`TC-041` ~ `TC-050`) — Tier 1
| ID | 시나리오 | 주입 조건 | 통과 기준 (Pass Criteria) |
| :---: | :--- | :--- | :--- |
| `TC-041` | 파티션 키(`api_key_id`) 순서 라우팅 | 동일 `api_key_id`로 100건 연속 발행 | 100건 전량 동일 Kafka 파티션에 적재, 오프셋 단조 증가 |
| `TC-042` | At-least-once 중복 소비 멱등성 | 동일 `request_id` 5회 발행(단일 배치 + 분리 배치) | `usage_logs` 정확히 `1`건, `api_keys.credit_balance_micros` 정확히 `1`회 차감 |
| `TC-043` | 혼합 배치(정상 99 + FK 위반 1) 단건 격리 | 정상 99건 + `api_key_id=999999` 1건 동시 발행 | 정상 99건 `usage_logs` 적재, 불량 1건만 `llm.usage.dlq` → `failed_events(PENDING)` |
| `TC-044` | 독성 메시지(깨진 JSON / `request_id` 누락) | 파싱 불가 문자열 + `request_id: ""` 발행 | 재시도 없이 즉시 DLQ → `failed_events` 적재, 후속 정상 메시지 소비 정상 지속 |
| `TC-045` | 일시적 DB 오류 지수 백오프 재시도 | `TransientDataAccessException` 2회 주입 후 3회차 성공 / 4회 연속 실패 | 2회 실패 후 3회차 복구 시 정상 적재, 3회 초과 실패 시 DLQ 이동 (`retry_count=3`) |
| `TC-046` | 교차 키 배치 동시 소비 데드락 방어 | `concurrency=3` 컨슈머에 20개 키 교차 이벤트 3,000건 투입 | `api_key_id ASC` 정렬로 MySQL Deadlock `0`건, 3,000건 전량 적재 |
| `TC-047` | Kafka 실패 → Tier 2 Redis Fallback List 드레인 | Kafka 발행 실패 시 `tg:fallback:usage_events` 적재 → 브로커 복구 후 드레인 | Redis List `0` 소진, Kafka 재발행 완료, 유실 `0`건 |
| `TC-048` | Redis Fallback List 상한(100,000건) `LTRIM` 방어 | 리스트 크기 초과 주입 시나리오 | 리스트 길이 `<= 100,000` 유지, `fallback_pushed_total` / `drained_total` 일치 |
| `TC-049` | Kafka + Redis 동시 실패 → Tier 3 로컬 NDJSON | Kafka·Redis 모두 실패 시 이벤트 발행 | `./logs/usage-fallback.ndjson`에 JSON 라인 정상 기록, 큐 초과 시 `dropped_total` 증가 |
| `TC-050` | `jpa-saveall` vs `jdbc-bulk` 정합성 동등성 | 동일 1,000건 이벤트(중복 50건 포함)를 두 모드로 각각 실행 | 두 모드 모두 `usage_logs` 950건 및 `api_keys` 최종 잔액 100% 동일 |

### 영역 6. SSE 스트리밍 수명주기 (`TC-051` ~ `TC-060`) — Tier 1
| ID | 시나리오 | 주입 조건 | 통과 기준 (Pass Criteria) |
| :---: | :--- | :--- | :--- |
| `TC-051` | SSE 정상 완료 & 헤더/정산 검증 | `stream: true`, 20토큰 정상 스트리밍 | `text/event-stream`, `no-cache`, `X-Accel-Buffering: no`, `data: [DONE]`, `COMPLETED` 과금 정확, `active_connections == 0` |
| `TC-052` | SSE 15초 유휴 하트비트 | 업스트림이 청크 간 17초 지연 발생 | 클라이언트 수신 스트림에 `:keep-alive` 또는 `: keep-alive` 코멘트 포함 |
| `TC-053` | SSE 1토큰 직후 클라이언트 강제 이탈 | 1번째 청크 수신 즉시 소켓 종료 | 업스트림 즉시 중단, `CANCELLED` 기록, `prompt + 1` 토큰 기준 정산·미사용분 환불 |
| `TC-054` | SSE 중간 이탈 시 중복 콜백 방지 | 50% 시점 이탈(`onError` + `onCompletion` 동시 트리거) | `AtomicBoolean`으로 사후 정산 및 Kafka 이벤트 정확히 `1`회만 실행 |
| `TC-055` | SSE 업스트림 `drop_after_tokens=5` 중도 끊김 | 5토큰 후 업스트림 소켓 강제 절단 | `event:error` (`UPSTREAM_STREAM_INTERRUPTED`) 수신, **100% 전액 환불(`cost=0`)**, `FAILED` 기록 |
| `TC-056` | SSE `[DONE]` 누락 정상 EOF | 업스트림이 `[DONE]` 없이 스트림 종료 | 불완전 스트림 판정 → `event:error` 전송, **100% 환불**, `FAILED` 기록 |
| `TC-057` | SSE 핸드셰이크 503/429 실패 (Accept: text/event-stream) | `Accept: text/event-stream` 헤더 + 업스트림 503 | `HttpMediaTypeNotAcceptableException` 없이 `503` JSON 에러 반환, 100% 환불 |
| `TC-058` | `SseEmitter` 타임아웃 만료 정리 | 짧은 테스트 타임아웃 초과 | 업스트림 스트림 닫기 + `CANCELLED` 정산 + `active_connections == 0` |
| `TC-059` | 동시 200 SSE 중 100건 무작위 이탈 | 200 가상 스레드 동시 SSE, 절반 무작위 시점 절단 | `active_connections == 0`, 정상/이탈 전건 정산 합계 == Redis 잔액 차감 (`0 micros` 오차) |
| `TC-060` | JFR `jdk.VirtualThreadPinned` 0건 검증 | `phase4,thread-virtual` SSE 실행 중 JFR 기록 분석 | `com.tokengate.gateway.phase4.*` 경로 피닝 이벤트 **`0`건** |

### 영역 7. 업스트림 장애·Circuit Breaker·회색 장애 (`TC-061` ~ `TC-070`) — Tier 1
| ID | 시나리오 | 주입 조건 | 통과 기준 (Pass Criteria) |
| :---: | :--- | :--- | :--- |
| `TC-061` | Primary 503 폭주 CB 오픈 & Backup 폴백 | Primary 100% `503` 반환 | `min-calls` 도달 시 CB `OPEN`, 전건 `200 OK` + `X-Upstream-Node: backup` |
| `TC-062` | Primary 429 폭주 CB 오픈 & Backup 폴백 | Primary 100% `429` 반환 | CB `OPEN`, 전건 `200 OK` + `X-Upstream-Node: backup` |
| `TC-063` | 400/401/402 클라이언트 오류 CB 미반영 | 잘못된 요청/키/잔액 부족 20회 연속 호출 | CB 상태 `CLOSED` 유지 (실패율 `0%`) |
| `TC-064` | **순수 Slow Call 회색 장애 CB 오픈** | HTTP `readTimeout(15s)` 미만인 `3s < delay < 15s` 구간(예: **`3.5s` 지연 `200 OK`**) 응답을 연속 반환하여 타임아웃 오류와 분리된 순수 Slow Call 주입 | HTTP 에러 `0`건이어도 `slowCallDurationThreshold=3s`, `slowCallRateThreshold=50%` 초과로 CB `OPEN` → 빠른 Backup(`20ms`) 폴백 |
| `TC-065` | CB `OPEN` 상태 Primary 호출 완전 차단 | CB `OPEN` 직후 20회 요청 | Primary 수신 카운트 증가 **`0`건**, Backup `20`건 처리 |
| `TC-066` | CB `HALF_OPEN` 탐침 성공 → `CLOSED` 복구 | Primary 정상화 + `waitDurationInOpenState` 경과 후 5회 요청 | `HALF_OPEN → CLOSED` 전환, `X-Upstream-Node: primary` 복귀 |
| `TC-067` | CB `HALF_OPEN` 탐침 재실패 → `OPEN` 재차단 | `waitDurationInOpenState` 경과 후 Primary 여전히 `503` | 탐침 실패 즉시 `OPEN` 재전환, 요청은 Backup 폴백으로 `200 OK` 유지 |
| `TC-068` | Primary + Backup 동시 장애 | 두 업스트림 모두 `503` 반환 | `503 SERVICE_UNAVAILABLE` + `Retry-After: 5`, 예약 토큰·잔액 **100% 환불** |
| `TC-069` | SSE 초기 핸드셰이크 장애 시 Backup SSE 폴백 | Primary `503` 상태에서 `stream: true` 요청 | Backup SSE(`X-Upstream-Node: backup`)로 자동 폴백, `[DONE]` 정상 완주 |
| `TC-070` | SSE 중도 끊김 누적 시 CB 실패율 반영 | Primary `drop_after_tokens=3` 반복 발생 | Backup 재전송 없이 클라이언트 `event:error` 종료 + CB 실패율 집계 → 임계치 도달 시 CB `OPEN` |

### 영역 8. 네트워크 지옥 — Toxiproxy 라이브 장애 (`TC-071` ~ `TC-080`) — Tier 2
| ID | 시나리오 | Toxiproxy 주입 조건 | 통과 기준 (Pass Criteria) |
| :---: | :--- | :--- | :--- |
| `TC-071` | `gateway → mock-llm-primary` TCP Blackhole | `timeout` toxic (무응답 블랙홀) 30s | ReadTimeout 내 격리, CB `OPEN` → Backup 폴백, 스레드 고갈 `0`건 |
| `TC-072` | `gateway → mock-llm-primary` 극심한 지연+지터 | `latency=4000ms, jitter=1000ms` 30s | `slowCallDurationThreshold=3s`로 CB `OPEN` → Backup 폴백, P99 급락 확인 |
| `TC-073` | `gateway → mock-llm-primary` 대역폭 1KB/s 제한 | `bandwidth=1` (1 KB/s) 하 SSE 50연결 | 힙 폭증/OOM 없이 저속 중계 또는 타임아웃 격리, 종료 후 `active_sse == 0` |
| `TC-074` | `gateway → mock-llm-primary` 전송 중 TCP Reset | `reset_peer` toxic 주입 (JSON + SSE) | JSON은 Backup 폴백/`502` 환불, SSE는 `event:error` + 100% 환불 |
| `TC-075` | `gateway → Redis` 지연 800ms (> 500ms timeout) | `latency=800ms` 20s | Fail-Closed `503` 즉시 격리, 미처리 `500` `0`건, toxic 제거 후 5초 내 `200 OK` 복구 |
| `TC-076` | `gateway → Redis` TCP Blackhole | `timeout=0` 20s | Prompt Cache Fail-Open, Auth DB Fallback(Bulkhead 20), Rate-Limit `503` 격리 |
| `TC-077` | `gateway → Redis` TCP Reset Flapping | 3초 간격 `reset_peer` 5회 반복 | Lettuce 자동 재연결, Flapping 종료 후 5초 내 `100%` 정상 복구 |
| `TC-078` | `billing-worker → MySQL` 2,000ms 지연 | `latency=2000ms` 30s + 100 RPS 부하 | **`gateway-api` P99 변화 < 10%** (완전 비동기 격리 증명), Lag 일시 증가 후 0 복귀 |
| `TC-079` | `billing-worker → MySQL` 10초 TCP Blackhole | `timeout=0` 10s + 100 RPS 부하 | `gateway-api` HTTP 200 `>= 99.9%`, 워커 백오프 재시도 후 Lag `0` 해소·유실 `0`건 |
| `TC-080` | `gateway → mock-llm` 패킷 10B 단위 분할 (`slicer`) | `slicer(avg=10B, delay=5ms)` 하 SSE 스트리밍 | 분할된 SSE JSON 라인 100% 정상 파싱, 토큰 누락·과금 오차 `0` |

### 영역 9. 운영·배포·마이그레이션 (`TC-081` ~ `TC-090`) — Tier 2
| ID | 시나리오 | 주입 조건 | 통과 기준 (Pass Criteria) |
| :---: | :--- | :--- | :--- |
| `TC-081` | `gateway-api` JSON 부하 중 Graceful Shutdown | Windows `Stop-Process(SIGKILL)` 함정 방지를 위해 Docker 컨테이너 `docker stop` 또는 테스트 전용 `/actuator/shutdown`으로 100 RPS 중 Graceful Drain 실행 (`timeout=30s`) | 신규 요청 거절, 진행 중 요청 완료 후 정상 종료, 비정상 끊김·미정산·Kafka 유실 `0`건 |
| `TC-082` | `gateway-api` SSE 100연결 중 Graceful Shutdown | 100 동시 SSE 유지 중 `docker stop` / `/actuator/shutdown` 실행 | 진행 중 SSE 완료 또는 `CANCELLED` 부분 정산 + Kafka 발행 완료 후 정상 종료, 잔액 오차 `0` |
| `TC-083` | `billing-worker` 소비 부하 중 Graceful Shutdown | 배치 소비 중 `docker stop` / `/actuator/shutdown` 실행 | 진행 중 트랜잭션 + 오프셋 커밋 후 정상 종료, 재기동 시 중복/유실 `0`건 |
| `TC-084` | `billing-worker` 소비 부하 중 `SIGKILL` 강제 종료 | 200 RPS 부하 중 `kill -9` → 5초 후 재기동 | 미커밋 오프셋 재소비 발생하나 `request_id` 멱등성으로 중복 적재 `0`건·이중 차감 `0`건·유실 `0`건 |
| `TC-085` | `billing-worker` 2대 기동 → 1대 종료 (리밸런싱) | 워커 2대(파티션 3+3) 부하 중 1대 종료 → 6+0 재배치 | 리밸런싱 완료 후 Lag `0`, 전체 적재 건수 == 요청 건수 (중복/유실 `0`) |
| `TC-086` | **대용량(20만 건+) 트래픽 중 Flyway Online DDL** | 최소 **20만 건 이상** 적재된 `usage_logs`에 100 RPS 유입 중 실제 수 초 소요되는 `ALTER TABLE usage_logs ADD INDEX idx_usage_logs_status_created (status, created_at), ALGORITHM=INPLACE, LOCK=NONE` 실행 | DDL 수행 중 `gateway-api` 에러 `0%`, `billing-worker` 락 타임아웃 `0`건, 이후 원복 `DROP INDEX` 통과 |
| `TC-087` | Phase 2 → Phase 3 라이브 무중단 전환(Cutover) | Phase 2 300건 → 전환 → Phase 3 300건 | 전 계좌 1,002개 대사 오차 **`0 micros`** |
| `TC-088` | Phase 3 → Phase 2 라이브 롤백(Rollback) | Kafka Lag `0` 확인 후 Phase 2 롤백 200건 | 전 계좌 1,002개 대사 오차 **`0 micros`** |
| `TC-089` | `gateway-api` 2대 수평 확장 (`:8080` + `:8082`) | 동일 Hot Key로 2대 인스턴스에 동시 50스레드 잔액 경계 부하 | Redis Lua 공유로 초과 차감 `0`건, 양 인스턴스 합산 과금 == DB 원장 |
| `TC-090` | `X-Request-Id` 종단간 추적성(E2E) | 커스텀 `X-Request-Id` 10건 전송 | 응답 헤더 == `gateway-api` JSON 로그 MDC == Kafka 이벤트 == MySQL `usage_logs.request_id` 100% 일치 |

### 영역 10. 복합 장애·장기·최종 재무 대사 (`TC-091` ~ `TC-100`) — Tier 2
| ID | 시나리오 | 주입 조건 | 통과 기준 (Pass Criteria) |
| :---: | :--- | :--- | :--- |
| `TC-091` | **장기 Soak 테스트 (10분 연속 JSON + SSE 혼합 부하)** | 200 RPS JSON + 200 동시 SSE 10분 연속 유지 | JVM Heap 톱니 안정(누수 없음), GC Pause P99 `< 100ms`, Error Rate `< 0.1%`, 종료 후 `active_sse == 0` |
| `TC-092` | `-Xmx256m` 극한 힙 압박 보호 및 자가 복구 | `-Xmx256m`에서 SSE 1,500 VU 급증 후 100 VU로 하향 | 동시 SSE 상한선 또는 메모리 보호 동작으로 **JVM 크래시(`OOM` 종료) `0`건 + 부하 완화 후 `200 OK` 정상 복귀** (명시적 PASS 기준) |
| `TC-093` | **복합 장애 1: Primary 503 폭주 + Kafka 20초 중단 동시** | 100 RPS 중 Primary 503 + `docker stop kafka` 동시 | Backup 폴백으로 HTTP 200 유지 + Redis Fallback List 피신, 복구 후 Lag `0` & 유실 `0`건 |
| `TC-094` | **복합 장애 2: SSE 500개 강제 절단 + 워커 `SIGKILL` 동시** | 1,000 SSE 중 500개 2s 절단 시점에 워커 강제 종료 후 재기동 | 재기동 후 이탈 건 전량 `CANCELLED` 적재, 1,002계좌 환불 오차 **`0 micros`** |
| `TC-095` | **복합 장애 3: Kafka + Redis 동시 15초 중단** | 100 RPS 중 Kafka + Redis 동시 중단 후 재기동 | Fail-Closed `503` 격리 + 진행 중 완료 건 NDJSON 피신, 재기동 후 자동 복구 |
| `TC-096` | **Tier 3 로컬 NDJSON 재처리(Replay) 검증** | `usage-fallback.ndjson`에 피신된 50건 재주입 스크립트 실행 | 50건 전량 `usage_logs` 적재, 재실행 시 멱등성으로 중복 `0`건 |
| `TC-097` | **`failed_events` DLQ 운영 재처리(Replay) 검증** | `failed_events(PENDING)` 레코드 원인 보정 후 재처리 실행 | `usage_logs` 정상 적재 + `failed_events.status='REPLAYED'`, `resolved_at IS NOT NULL` |
| `TC-098` | **Redis `FLUSHDB` 재해 복구(DR) 시뮬레이션** | Kafka Lag `0` 확인 → `redis-cli FLUSHDB` → 200건 추가 트래픽 | MySQL 원장에서 잔액/메타 자동 재하이드레이션, 1,002계좌 오차 **`0 micros`** |
| `TC-099` | Prometheus & Grafana 핵심 메트릭 전수 감사 | `/actuator/prometheus` 및 Prometheus `/api/v1/targets` 점검 | 전 모듈 `UP`, 커스텀 메트릭 7군(`prompt_cache`, `sse`, `circuitbreaker`, `kafka_fallback`, `billing`, `hikaricp`, `jvm`) 모두 수집 확인 |
| `TC-100` | **최종 1,002계좌 전수 재무 대사 (`reconcile-balances.ps1`)** | Phase 6 전 시나리오 완료 후 전 계좌 감사 실행 | `total_accounts_checked == 1002`, `mysql_ledger_mismatches == 0`, `redis_mysql_mismatches == 0` (**오차 `0 micros` 최종 PASS**) |

---

## 4. 승인 후 실행 순서
1. **Step 2 (인프라·Graceful Shutdown 사전 준비):** `docker-compose.yml`에 `toxiproxy` 추가, `server.shutdown=graceful` 설정 확인, `NDJSON`/`DLQ` 재처리 유틸 작성.
2. **Step 3 (Tier 1 `TC-001 ~ TC-070` 구현 및 1차 실행):** JUnit 5 스위트 작성 → 1차 실행 스냅샷(`run1-raw.json`) 고정 → 발견된 실제 버그/허점 수정 → 최종 실행.
3. **Step 4 (Tier 2 `TC-071 ~ TC-100` 구현 및 1차 실행):** Toxiproxy + k6 + `SIGTERM`/`SIGKILL` + Online DDL + Soak + 복합 장애 실행 → 1차 실패 건 조치 → 최종 실행.
4. **Step 5 (`VERIFICATION_REPORT.md` 자동 생성):** `1차 결과 | 실패 원인 및 코드/설정 조치 내역 | 최종 결과` 100건 전체 표 생성 및 최종 보고.
