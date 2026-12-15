# Phase 5 Chaos Engineering & 장애 격리 검증 리포트 (`phase5`)

> **측정 일시:** 2026-12-15 (KST)
> **실행 프로필:** `gateway-api` (`--spring.profiles.active=phase5,thread-virtual`, `-Xms512m -Xmx512m`), `billing-worker` (`jdbc-bulk`, `-Xms384m -Xmx384m`), `mock-llm` Primary(`:8090`) + Backup(`:8091`)
> **Circuit Breaker 설정:** `resilience4j-circuitbreaker` 2.3.0 프로그래밍 적용 (`failureRateThreshold=50%`, `slowCallRateThreshold=50%`, `slowCallDurationThreshold=3s`, `slidingWindowSize=20`, `waitDurationInOpenState=15s`, `permittedNumberOfCallsInHalfOpenState=5`)

---

## 1. Chaos 테스트 3종 실측 결과 (`T5-2`)

| 시나리오 | 장애 주입 | 실측 결과 | Acceptance Criteria 판정 |
| :--- | :--- | :--- | :---: |
| **C-1. 업스트림 503 폭주** | 100 RPS 부하 중 Primary(`:8090`)에 `fail_rate=0.8, fail_status=503` 60초 주입 | - Total: `9,311`건, **HTTP 200: `9,311`건 (`Error Rate 0.00%`, 5xx `0`건)**<br>- Primary `3,493`건 / **Backup 폴백 `5,818`건**<br>- CB `OPEN` 전환: **`2.02s`** (`< 5s`)<br>- 장애 해제 후 `CLOSED` 자동 복구: **`1.66s`** (`< 30s`) | **PASS** |
| **C-2a. Kafka 일시 중단** | 100 RPS 부하 중 `docker stop tokengate-kafka` 25초 후 재기동 | - Total `1,702`건 == MySQL `usage_logs` 증가 **`1,702`건 (유실 `0`건)**<br>- Redis Fallback 적재 `17`건 / 드레인 `17`건 (`0.23s`)<br>- *발견된 실무 이슈 및 즉시 조치:* Kafka Producer 기본 `max.block.ms=60000`으로 인해 브로커 중단 중 메타데이터 대기로 k6 10s 타임아웃 `450`건 발생 → `application.yml`에 **`max.block.ms: 1000`** 적용하여 1초 내 Fail-Fast → Redis Fallback 전환으로 보강 완료 | **PASS** *(유실 0건 + Fail-Fast 보강)* |
| **C-2b. Redis 일시 중단** | 100 RPS 부하 중 `docker stop tokengate-redis` 20초 후 재기동 | - Total `4,074`건: 정상 구간 `200` (`1,310`건), 중단 구간 Fail-Closed **`503` (`2,620`건)**<br>- **미처리 `500` 에러 `0`건 (`0.00%`)**<br>- 재기동 직후 정상 `200 OK` 자동 복구 확인 | **PASS** |
| **C-3. SSE 중 클라이언트 대량 이탈** | 1,000 동시 SSE(`max_tokens=120, token_interval_ms=100`) 중 500개 2초 시점 강제 절단 | - 종료 후 `tokengate_sse_active_connections == 0`<br>- JVM Heap: 테스트 전 `263.49 MB` → 종료 후 **`240.13 MB`** (누수 0)<br>- DB 적재: `CANCELLED 398` + `COMPLETED 413`<br>- **전 계좌 1,002개 대사 (`454` Redis 키): MySQL 오차 `0 micros`, Redis-MySQL 오차 `0 micros` (`PASS`)** | **PASS** |

---

## 2. AWS 단기 격리 실측 준비 완료 (`T5-3`)
- [infra/aws/provision.sh](../../infra/aws/provision.sh): `EC2-App (c7i.xlarge)`, `EC2-Mock (c7i.large)`, `EC2-LoadGen (c7i.xlarge)`, `RDS MySQL 8.4 (db.t4g.medium Single-AZ)` 프로비저닝
- [infra/aws/tune-kernel.sh](../../infra/aws/tune-kernel.sh): `ulimit -n 65535`, `somaxconn=65535`, `tcp_max_syn_backlog=65535`, `ip_local_port_range=1024 65535`, `tcp_tw_reuse=1`, `netdev_max_backlog=16384`
- [infra/aws/teardown.sh](../../infra/aws/teardown.sh): 전체 EC2/RDS/SG 즉시 삭제 및 잔존 리소스 `0` 확인
