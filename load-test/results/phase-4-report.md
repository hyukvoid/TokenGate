# Phase 4 SSE 스트리밍 & Platform vs Java 25 Virtual Threads 벤치마크 리포트 (`phase4`)

> **측정 일시:** 2026-12-15 (KST)
> **실행 환경:** Spring MVC(`SseEmitter`) 유지, `mock-llm` (`max_tokens=100`, `token_interval_ms=100`, `delay_ms=30` → 스트림당 약 10초 유지), Kafka 비동기 과금(`billing-worker`, `jdbc-bulk`) 활성화.
> **비교 대상:**
> - `thread-platform`: Tomcat 200 Platform Threads + `SseEmitter` 중계용 고정 200 Platform ThreadPool (`-Xmx512m`)
> - `thread-virtual`: Java 25 Virtual Threads (`spring.threads.virtual.enabled=true`) + `Executors.newVirtualThreadPerTaskExecutor()` (`-Xmx512m` 및 `-Xmx256m` 한계 테스트)

---

## 1. 동시 SSE 1,000 커넥션 대조 비교 (`-Xmx512m`, 15s ramp + 60s hold + 15s ramp-down)

| 지표 카테고리 | 세부 지표 | `thread-platform` (200+200) | `thread-virtual` (Java 25 VT) | 변화량 (개선 폭) |
| :--- | :--- | :---: | :---: | :---: |
| **Concurrency** | `Target VUs / Active SSE Max` | `1,000 / 1,000` | `1,000 / 996` | 동시 1,000 연결 유지 |
| **Throughput** | `Total Completed Streams ([DONE])` | `7,866` (`0` failed) | `7,540` (`1` failed, `0.01%`) | 정상 완주 |
| **TTFT (핵심)** | `TTFT P50 (ms)` | **`8,314.83 ms`** | **`93.42 ms`** | **-98.9% (89.0× 빠름)** |
| **TTFT (핵심)** | `TTFT P95 (ms)` | **`10,060.25 ms`** | **`699.62 ms`** | **-93.0% (14.4× 빠름)** |
| **TTFT (핵심)** | `TTFT P99 (ms)` | **`10,236.08 ms`** | **`1,503.33 ms`** | **-85.3% (6.8× 빠름)** |
| **Total Stream** | `Full Stream P95 (ms)` | `11,534.46` | `12,023.46` | 100토큰 × 100ms ≈ 10s+ |
| **OS Threads** | `Live Platform Threads (Max)` | **`369`개** | **`135`개** (JFR 검증 run: `113`개) | **-63.4% OS 스레드 절감** |
| **JVM Memory** | `Heap Used Max / Post-test (MB)` | `460.76 / 377.06` | `507.87 / 360.43` (JFR run: `459.9 / 217.9`) | 종료 후 정상 회수 |
| **JVM GC** | `GC Pause Max / Count / Total (ms)` | `34 ms / 37회 / 719 ms` | `198 ms / 63회 / 1,957 ms` | 동시 활성 스트림 5배 증가로 힙 압력 상승 |
| **Resource Leak** | `Active SSE Post-test` | **`0`** | **`0`** | `SseEmitter` 누수 0건 |

### 핵심 원인 분석: 왜 `thread-platform`의 TTFT P50이 8.3초까지 폭증했는가?
- `SseEmitter` 자체는 비동기 서블릿으로 1,000개 HTTP 연결을 즉시 수락했지만, **스트림 중계용 `sseRelayExecutor`가 고정 200 Platform ThreadPool로 제한**되어 있어 나머지 **800개 스트림이 실행 큐에서 대기**했다.
- 각 스트림이 10초간 스레드를 점유하므로 큐에 들어간 요청은 첫 번째 토큰(TTFT)을 받기까지 평균 **8.3초~10.2초**를 대기했다.
- 반면 `thread-virtual`은 1,000개 스트림 전부가 즉시 가상 스레드에 배정되어 동시에 업스트림을 읽기 시작하므로 **TTFT P50이 `93.4ms`로 89배 단축**되었고, OS 플랫폼 스레드 수는 **`369개 → 135개(-63.4%)`**로 줄어들었다.

---

## 2. `-Xmx256m` 힙 상한선 한계 재현 (`thread-virtual`, 2,000 Concurrent SSE VUs)

| 실행 조건 | Total Streams | Error Rate | TTFT P50 / P95 | 관찰 결과 |
| :--- | :---: | :---: | :---: | :--- |
| `thread-virtual`, **2,000 VU**, **`-Xmx256m`** | `4,000` | **`100.00%`** | `46,219 ms / 47,509 ms` | **의도적 힙 한계 재현 성공:** 동시 2,000개 SSE 커넥션의 `HttpClient` 스트림 버퍼 + Tomcat NIO 버퍼 + JSON 직렬화 객체(~250KB/연결)가 `-Xmx256m`을 초과하여 GC 스래싱 및 타임아웃 발생. |

- **도출된 용량 산정 기준:** Java 25 Virtual Threads는 스레드 스택 병목을 제거하지만, **커넥션당 힙 버퍼(~200~250KB)는 물리적으로 비례**한다. 동시 1,000 SSE 커넥션 안정 운영에는 최소 `-Xmx512m`이 필요하며, 2,000~5,000 동시 SSE 운영 시에는 `-Xmx1g ~ 2g` 할당이 필수적이다.

---

## 3. JFR 프로파일링 및 `jdk.VirtualThreadPinned` 검증 (`phase4-jfr-verify.jfr`)

JDK 25 `jcmd <PID> JFR.dump` + `jfr summary` / `jfr print --events jdk.VirtualThreadPinned` (Duration `98s`, 1,000 VU, `-Xmx512m`):

| JFR 이벤트 | 발생 건수 | 분석 |
| :--- | :---: | :--- |
| `jdk.VirtualThreadPinned` (전체) | `22`건 | **전량 기동 직후 30ms(`16:51:28.807 ~ .837`) 내 콜드스타트 클래스 로딩** (`ClassLoader.loadClass` → `Hibernate StandardSqmTranslatorFactory`)에서 발생 |
| `jdk.VirtualThreadPinned` (**`SseStreamingService` / 정상 부하 구간**) | **`0`건** | **SSE 중계 I/O 및 정상 트래픽 구간 피닝 0건 확인** |
| `jdk.GarbageCollection` (Young / Old) | `54`건 (`41` Young / `13` Old) | 부하 종료 후 힙 `459.9 MB → 217.9 MB` 정상 회수 |
| `jdk.VirtualThreadSubmitFailed` | **`0`건** | 가상 스레드 스케줄러 포화 없음 |

---

## 4. `T4-3` SSE 통합 테스트 검증 결과 (`Phase4SseIntegrationTest` 3/3 PASSED)
1. `happyPathSseStreamsAllTokensAndSettlesActualCost`: 정상 SSE 스트리밍(`data: [DONE]`), 실제 토큰 기준 사후 정산, Kafka `COMPLETED` 적재, `activeConnections == 0`.
2. `clientEarlyDisconnectCancelsUpstreamAndRefundsUnusedReservation`: 클라이언트 강제 이탈 시 업스트림 즉시 취소, 부분 전송 토큰 기준 과금 및 미사용 예약분 환불, Kafka `CANCELLED` 적재, `activeConnections == 0`.
3. `upstreamMidStreamDropEmitsErrorEventAndRefunds100Percent`: 업스트림 중도 끊김(`drop_after_tokens=5`) 시 `event: error` (`UPSTREAM_STREAM_INTERRUPTED`) 전송, **100% 전액 환불(`cost_micros=0`)**, Kafka `FAILED` 적재.

---

## 5. 원본 아티팩트
- `load-test/results/phase4-thread-platform-1000vu-512m-obs.json`, `phase4-thread-platform-1000vu-512m-summary.json`
- `load-test/results/phase4-thread-virtual-1000vu-512m-obs.json`, `phase4-thread-virtual-1000vu-512m-summary.json`
- `load-test/results/phase4-thread-virtual-2000vu-256m-summary.json`
- `load-test/results/phase4-jfr-verify-obs.json`
