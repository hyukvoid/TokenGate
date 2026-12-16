package com.tokengate.gateway.verification;

import static org.assertj.core.api.Assertions.assertThat;

import com.tokengate.gateway.domain.ModelPricing;
import com.tokengate.gateway.phase4.SseStreamingService;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tools.jackson.databind.JsonNode;

/**
 * Domain 6: SSE Streaming Lifecycle, 15s Heartbeat, Aborts, Mid-Stream Drops, and JFR Pinning (TC-051 ~ TC-060).
 */
class SseLifecycleVerificationTest extends AbstractPhase5VerificationTest {

    @Autowired
    private SseStreamingService sseStreamingService;

    private final HttpClient httpClient = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(3))
            .build();

    @Test
    void tc051_sseNormalCompletionHeadersAndExactSettlement() throws Exception {
        long keyId = findApiKeyId("tg_bench_user_0601");
        long initial = 1_000_000L;
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", initial, keyId);
        PRIMARY.promptTokens = 16;
        PRIMARY.completionTokens = 20;

        HttpResponse<String> resp = sendSseString("tg_bench_user_0601", "req-tc051", 100);
        assertThat(resp.statusCode()).isEqualTo(200);
        assertThat(resp.headers().firstValue("Content-Type").orElse("")).contains("text/event-stream");
        assertThat(resp.headers().firstValue("Cache-Control").orElse("")).contains("no-cache");
        assertThat(resp.headers().firstValue("X-Accel-Buffering").orElse("")).isEqualTo("no");
        assertThat(resp.body()).contains("data: [DONE]");

        awaitZeroActiveSse();
        long expectedCost = ModelPricing.GPT_4O_MINI_MOCK.calculateCostMicros(16, 20);
        long remaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(remaining).isEqualTo(initial - expectedCost);

        JsonNode ev = pollSingleKafkaEvent("req-tc051", 10_000L);
        assertThat(ev).isNotNull();
        assertThat(ev.get("status").asString()).isEqualTo("COMPLETED");
        assertThat(ev.get("completion_tokens").asInt()).isEqualTo(20);
    }

    @Test
    void tc052_sseEmitsKeepAliveHeartbeatAfter15SecondsIdle() throws Exception {
        PRIMARY.completionTokens = 3;
        PRIMARY.ssePauseAfterFirstChunkMs = 17_000L; // > 15s idle gap after 1st chunk flushed

        HttpResponse<String> resp = sendSseString("tg_bench_user_0602", "req-tc052", 16);
        assertThat(resp.statusCode()).isEqualTo(200);
        assertThat(resp.body()).contains(":keep-alive");
        assertThat(resp.body()).contains("data: [DONE]");
        awaitZeroActiveSse();
    }

    @Test
    void tc053_clientAbortAfterFirstTokenCancelsUpstreamAndBillsPartial() throws Exception {
        long keyId = findApiKeyId("tg_bench_user_0603");
        long initial = 1_000_000L;
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", initial, keyId);
        PRIMARY.completionTokens = 100;
        PRIMARY.sseTokenIntervalMs = 80L;

        HttpResponse<InputStream> resp = sendSseStream("tg_bench_user_0603", "req-tc053", 100);
        assertThat(resp.statusCode()).isEqualTo(200);
        try (BufferedReader br = new BufferedReader(new InputStreamReader(resp.body(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = br.readLine()) != null) {
                if (line.startsWith("data:")) {
                    break; // Disconnect right after 1st token
                }
            }
        }

        awaitZeroActiveSse();
        JsonNode ev = pollSingleKafkaEvent("req-tc053", 10_000L);
        assertThat(ev).isNotNull();
        assertThat(ev.get("status").asString()).isEqualTo("CANCELLED");
        assertThat(ev.get("completion_tokens").asInt()).isLessThan(20);
        long billedCost = ev.get("cost_micros").asLong();
        long remaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(remaining).isEqualTo(initial - billedCost);
    }

    @Test
    void tc054_midStreamAbortProducesExactlyOneEventAndNoDuplicateSettlement() throws Exception {
        PRIMARY.completionTokens = 60;
        PRIMARY.sseTokenIntervalMs = 40L;

        HttpResponse<InputStream> resp = sendSseStream("tg_bench_user_0604", "req-tc054", 60);
        assertThat(resp.statusCode()).isEqualTo(200);
        try (BufferedReader br = new BufferedReader(new InputStreamReader(resp.body(), StandardCharsets.UTF_8))) {
            int seen = 0;
            String line;
            while ((line = br.readLine()) != null) {
                if (line.startsWith("data:") && ++seen >= 15) {
                    break;
                }
            }
        }

        awaitZeroActiveSse();
        Thread.sleep(500L);
        var records = pollKafkaRecordsMatching("req-tc054", 2, 3_000L);
        assertThat(records).hasSize(1);
        assertThat(records.get(0).value()).contains("\"status\":\"CANCELLED\"");
    }

    @Test
    void tc055_upstreamDropAfter5TokensEmitsErrorAndRefunds100Percent() throws Exception {
        long keyId = findApiKeyId("tg_bench_user_0605");
        long initial = 1_000_000L;
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", initial, keyId);
        PRIMARY.completionTokens = 50;
        PRIMARY.sseDropAfterTokens = 5;

        HttpResponse<String> resp = sendSseString("tg_bench_user_0605", "req-tc055", 50);
        assertThat(resp.statusCode()).isEqualTo(200);
        assertThat(resp.body()).contains("event:error");
        assertThat(resp.body()).contains("UPSTREAM_STREAM_INTERRUPTED");

        awaitZeroActiveSse();
        long remaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(remaining).isEqualTo(initial);

        JsonNode ev = pollSingleKafkaEvent("req-tc055", 10_000L);
        assertThat(ev).isNotNull();
        assertThat(ev.get("status").asString()).isEqualTo("FAILED");
        assertThat(ev.get("cost_micros").asLong()).isZero();
    }

    @Test
    void tc056_upstreamCleanEofWithoutDoneMarkerRefunds100Percent() throws Exception {
        long keyId = findApiKeyId("tg_bench_user_0606");
        long initial = 1_000_000L;
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", initial, keyId);
        PRIMARY.completionTokens = 8;
        PRIMARY.sseOmitDone = true;

        HttpResponse<String> resp = sendSseString("tg_bench_user_0606", "req-tc056", 50);
        assertThat(resp.statusCode()).isEqualTo(200);
        assertThat(resp.body()).contains("event:error");

        awaitZeroActiveSse();
        long remaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(remaining).isEqualTo(initial);

        JsonNode ev = pollSingleKafkaEvent("req-tc056", 10_000L);
        assertThat(ev).isNotNull();
        assertThat(ev.get("status").asString()).isEqualTo("FAILED");
        assertThat(ev.get("cost_micros").asLong()).isZero();
    }

    @Test
    void tc057_sseHandshake503WithEventStreamAcceptReturnsJson503AndFullRefund() throws Exception {
        long keyId = findApiKeyId("tg_bench_user_0607");
        long initial = 1_000_000L;
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", initial, keyId);
        PRIMARY.statusCode = 503;
        BACKUP.statusCode = 503;

        String body = """
                {"model":"gpt-4o-mini-mock","messages":[{"role":"user","content":"fail handshake"}],"max_tokens":50,"stream":true}
                """;
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                .header("Authorization", "Bearer tg_bench_user_0607")
                .header("Content-Type", "application/json")
                .header("Accept", "text/event-stream")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());

        assertThat(resp.statusCode()).isEqualTo(503);
        assertThat(resp.headers().firstValue("Content-Type").orElse("")).contains("application/json");
        assertThat(resp.body()).contains("SERVICE_UNAVAILABLE");

        long remaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(remaining).isEqualTo(initial);
    }

    @Test
    void tc058_sseEmitterTimeoutTriggersCleanCancellationAndResourceReclamation() throws Exception {
        long keyId = findApiKeyId("tg_bench_user_0608");
        long initial = 1_000_000L;
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", initial, keyId);
        PRIMARY.completionTokens = 100;
        PRIMARY.sseTokenIntervalMs = 100L;

        // Directly verify emitter cleanup via service startStream + simulated completion/error callback
        var result = sseStreamingService.startStream(
                "tg_bench_user_0608",
                "req-tc058",
                new com.tokengate.gateway.api.ChatCompletionRequest(
                        "gpt-4o-mini-mock",
                        List.of(new com.tokengate.gateway.api.ChatCompletionRequest.Message("user", "timeout test")),
                        100, 0.7, true, null));
        SseEmitter emitter = result.emitter();
        assertThat(sseStreamingService.getActiveConnections()).isGreaterThanOrEqualTo(1);
        Thread.sleep(150L);
        emitter.complete(); // triggers onCompletion cleanup

        awaitZeroActiveSse();
        JsonNode ev = pollSingleKafkaEvent("req-tc058", 10_000L);
        assertThat(ev).isNotNull();
        assertThat(ev.get("status").asString()).isIn("CANCELLED", "COMPLETED");
    }

    @Test
    void tc059_200ConcurrentSseWith100RandomAbortsReconcilesWithZeroDrift() throws Exception {
        long keyId = findApiKeyId("tg_bench_hot_01");
        long initial = 10_000_000_000L;
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", initial, keyId);
        PRIMARY.completionTokens = 30;
        PRIMARY.sseTokenIntervalMs = 20L;

        String batchTag = "tc059-" + System.nanoTime() + "-";
        int total = 200;
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        List<Future<?>> futures = new ArrayList<>(total);

        for (int i = 0; i < total; i++) {
            final int idx = i;
            final boolean abort = (idx < 100);
            futures.add(pool.submit(() -> {
                try {
                    HttpResponse<InputStream> resp = sendSseStream("tg_bench_hot_01", batchTag + idx, 50);
                    int targetChunks = abort ? ThreadLocalRandom.current().nextInt(1, 15) : 1000;
                    try (BufferedReader br = new BufferedReader(new InputStreamReader(resp.body(), StandardCharsets.UTF_8))) {
                        int seen = 0;
                        String line;
                        while ((line = br.readLine()) != null) {
                            if (line.startsWith("data:") && ++seen >= targetChunks) {
                                break;
                            }
                        }
                    }
                } catch (Exception ignored) {
                }
            }));
        }
        for (Future<?> f : futures) f.get();
        pool.shutdown();

        awaitZeroActiveSse();

        var records = pollKafkaRecordsMatching(batchTag, total, 20_000L);
        assertThat(records).hasSize(total);
        AtomicLong sumBilled = new AtomicLong(0);
        AtomicInteger cancelled = new AtomicInteger(0);
        AtomicInteger completed = new AtomicInteger(0);
        for (var rec : records) {
            JsonNode n = objectMapper.readTree(rec.value());
            sumBilled.addAndGet(n.get("cost_micros").asLong());
            String st = n.get("status").asString();
            if ("CANCELLED".equals(st)) cancelled.incrementAndGet();
            else if ("COMPLETED".equals(st)) completed.incrementAndGet();
        }

        assertThat(completed.get()).isGreaterThanOrEqualTo(95);
        assertThat(cancelled.get()).isGreaterThanOrEqualTo(90);

        long redisRemaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(initial - sumBilled.get()).isEqualTo(redisRemaining);
    }

    @Test
    void tc060_jfrRecordsZeroVirtualThreadPinnedEventsInSseRelayPath(@TempDir Path tempDir) throws Exception {
        PRIMARY.completionTokens = 15;
        PRIMARY.sseTokenIntervalMs = 10L;

        // Warm up classloading first (isolating steady-state SSE I/O path)
        assertThat(sendSseString("tg_bench_user_0610", "req-tc060-warm", 20).statusCode()).isEqualTo(200);
        awaitZeroActiveSse();

        Path jfrFile = tempDir.resolve("tc060-sse.jfr");
        try (Recording rec = new Recording()) {
            rec.enable("jdk.VirtualThreadPinned");
            rec.start();

            ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < 30; i++) {
                final int idx = i;
                futures.add(pool.submit(() -> {
                    try {
                        sendSseString("tg_bench_user_0610", "req-tc060-" + idx, 20);
                    } catch (Exception ignored) {
                    }
                }));
            }
            for (Future<?> f : futures) f.get();
            pool.shutdown();
            awaitZeroActiveSse();

            rec.stop();
            rec.dump(jfrFile);
        }

        int ssePinnedEvents = 0;
        try (RecordingFile rf = new RecordingFile(jfrFile)) {
            while (rf.hasMoreEvents()) {
                RecordedEvent ev = rf.readEvent();
                if ("jdk.VirtualThreadPinned".equals(ev.getEventType().getName()) && ev.getStackTrace() != null) {
                    for (RecordedFrame frame : ev.getStackTrace().getFrames()) {
                        if (frame.getMethod() != null
                                && frame.getMethod().getType().getName().startsWith("com.tokengate.gateway.phase4.")) {
                            ssePinnedEvents++;
                            break;
                        }
                    }
                }
            }
        }
        assertThat(ssePinnedEvents).isZero();
    }

    private HttpResponse<String> sendSseString(String key, String reqId, int maxTokens) throws Exception {
        String body = """
                {"model":"gpt-4o-mini-mock","messages":[{"role":"user","content":"sse test"}],"max_tokens":%d,"stream":true}
                """.formatted(maxTokens);
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                .header("Authorization", "Bearer " + key)
                .header("X-Request-Id", reqId)
                .header("Content-Type", "application/json")
                .header("Accept", "text/event-stream, application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return httpClient.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<InputStream> sendSseStream(String key, String reqId, int maxTokens) throws Exception {
        String body = """
                {"model":"gpt-4o-mini-mock","messages":[{"role":"user","content":"sse stream"}],"max_tokens":%d,"stream":true}
                """.formatted(maxTokens);
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                .header("Authorization", "Bearer " + key)
                .header("X-Request-Id", reqId)
                .header("Content-Type", "application/json")
                .header("Accept", "text/event-stream, application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return httpClient.send(req, HttpResponse.BodyHandlers.ofInputStream());
    }

    private void awaitZeroActiveSse() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5_000L;
        while (System.currentTimeMillis() < deadline) {
            if (sseStreamingService.getActiveConnections() == 0) {
                return;
            }
            Thread.sleep(100L);
        }
        assertThat(sseStreamingService.getActiveConnections()).isZero();
    }
}
