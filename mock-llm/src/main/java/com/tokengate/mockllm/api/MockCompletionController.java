package com.tokengate.mockllm.api;

import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.OutputStream;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.ObjectMapper;

@RestController
public class MockCompletionController {

    private static final String[] TOKEN_VOCAB = {
            "InnoDB ", "uses ", "row ", "level ", "locking ", "for ", "high ", "concurrency ",
            "while ", "Redis ", "and ", "Kafka ", "decouple ", "gateway ", "throughput ", "cleanly. "
    };

    private final FaultInjectionState faultState;
    private final ObjectMapper objectMapper;

    public MockCompletionController(FaultInjectionState faultState, ObjectMapper objectMapper) {
        this.faultState = faultState;
        this.objectMapper = objectMapper;
    }

    @PostMapping("/mock/completions")
    public ResponseEntity<?> complete(
            @RequestBody MockCompletionRequest req,
            HttpServletResponse servletResponse) throws InterruptedException, IOException {
        FaultInjectionState.FaultConfig global = faultState.get();

        int delayMs = (global.overrideEnabled() && global.delayMs() != null)
                ? Math.max(0, global.delayMs())
                : req.resolvedDelayMs();
        int jitterMs = req.resolvedJitterMs();
        double failRate = global.overrideEnabled() ? global.failRate() : req.resolvedFailRate();
        int failStatus = global.overrideEnabled() ? global.failStatus() : req.resolvedFailStatus();

        long totalDelay = delayMs + (jitterMs > 0 ? ThreadLocalRandom.current().nextInt(jitterMs + 1) : 0L);
        if (totalDelay > 0) {
            Thread.sleep(totalDelay);
        }

        if (failRate > 0.0 && ThreadLocalRandom.current().nextDouble() < failRate) {
            HttpStatus status = failStatus == 429 ? HttpStatus.TOO_MANY_REQUESTS : HttpStatus.SERVICE_UNAVAILABLE;
            return ResponseEntity.status(status).body(Map.of(
                    "error", Map.of(
                            "code", status == HttpStatus.TOO_MANY_REQUESTS ? "UPSTREAM_RATE_LIMITED" : "UPSTREAM_OVERLOADED",
                            "message", "Simulated upstream fault (" + failStatus + ")",
                            "request_id", req.requestId() != null ? req.requestId() : ""
                    )
            ));
        }

        String completionId = "chatcmpl-" + (req.requestId() != null && !req.requestId().isBlank()
                ? req.requestId()
                : UUID.randomUUID());
        long created = Instant.now().getEpochSecond();
        String model = req.resolvedModel();
        int promptTokens = req.resolvedPromptTokens();
        int completionTokens = req.resolvedMaxTokens();

        if (!req.isStream()) {
            String content = generateContent(completionTokens);
            Map<String, Object> body = Map.of(
                    "id", completionId,
                    "object", "chat.completion",
                    "created", created,
                    "model", model,
                    "choices", List.of(Map.of(
                            "index", 0,
                            "message", Map.of("role", "assistant", "content", content),
                            "finish_reason", "stop"
                    )),
                    "usage", Map.of(
                            "prompt_tokens", promptTokens,
                            "completion_tokens", completionTokens,
                            "total_tokens", promptTokens + completionTokens
                    )
            );
            return ResponseEntity.ok(body);
        }

        int tokenIntervalMs = req.resolvedTokenIntervalMs();
        int dropAfter = req.resolvedDropAfterTokens();

        servletResponse.setStatus(HttpServletResponse.SC_OK);
        servletResponse.setContentType(MediaType.TEXT_EVENT_STREAM_VALUE);
        servletResponse.setCharacterEncoding("UTF-8");
        servletResponse.setHeader("Cache-Control", "no-cache");
        servletResponse.setHeader("X-Accel-Buffering", "no");

        OutputStream outputStream = servletResponse.getOutputStream();
        try {
            for (int i = 0; i < completionTokens; i++) {
                if (dropAfter > 0 && i >= dropAfter) {
                    throw new IOException("Simulated mid-stream drop after " + dropAfter + " tokens");
                }
                String token = TOKEN_VOCAB[i % TOKEN_VOCAB.length];
                Map<String, Object> delta = (i == 0)
                        ? Map.of("role", "assistant", "content", token)
                        : Map.of("content", token);
                Map<String, Object> chunk = Map.of(
                        "id", completionId,
                        "object", "chat.completion.chunk",
                        "created", created,
                        "model", model,
                        "choices", List.of(Map.of("index", 0, "delta", delta))
                );
                writeSseData(outputStream, objectMapper.writeValueAsString(chunk));
                if (tokenIntervalMs > 0) {
                    Thread.sleep(tokenIntervalMs);
                }
            }

            Map<String, Object> finalChunk = Map.of(
                    "id", completionId,
                    "object", "chat.completion.chunk",
                    "created", created,
                    "model", model,
                    "choices", List.of(Map.of("index", 0, "delta", Map.of(), "finish_reason", "stop")),
                    "usage", Map.of(
                            "prompt_tokens", promptTokens,
                            "completion_tokens", completionTokens,
                            "total_tokens", promptTokens + completionTokens
                    )
            );
            writeSseData(outputStream, objectMapper.writeValueAsString(finalChunk));
            writeSseData(outputStream, "[DONE]");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return null;
    }

    @PostMapping("/mock/admin/faults")
    public ResponseEntity<FaultInjectionState.FaultConfig> updateFaults(
            @RequestBody FaultInjectionState.FaultConfig config) {
        return ResponseEntity.ok(faultState.update(config));
    }

    @GetMapping("/mock/admin/faults")
    public ResponseEntity<FaultInjectionState.FaultConfig> getFaults() {
        return ResponseEntity.ok(faultState.get());
    }

    private static void writeSseData(java.io.OutputStream out, String payload) throws IOException {
        out.write(("data: " + payload + "\n\n").getBytes(java.nio.charset.StandardCharsets.UTF_8));
        out.flush();
    }

    private static String generateContent(int tokens) {
        StringBuilder sb = new StringBuilder(tokens * 8);
        for (int i = 0; i < tokens; i++) {
            sb.append(TOKEN_VOCAB[i % TOKEN_VOCAB.length]);
        }
        return sb.toString().trim();
    }
}
