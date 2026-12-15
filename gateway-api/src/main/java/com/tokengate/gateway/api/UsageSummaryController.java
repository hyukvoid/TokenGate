package com.tokengate.gateway.api;

import com.tokengate.gateway.common.logging.RequestIdMdcFilter;
import com.tokengate.gateway.domain.UsageLogRepository;
import com.tokengate.gateway.strategy.ApiKeyAuthStrategy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class UsageSummaryController {

    private static final Duration MAX_RANGE = Duration.ofDays(31);

    private final ApiKeyAuthStrategy authStrategy;
    private final UsageLogRepository usageLogRepository;

    public UsageSummaryController(
            ApiKeyAuthStrategy authStrategy,
            UsageLogRepository usageLogRepository) {
        this.authStrategy = authStrategy;
        this.usageLogRepository = usageLogRepository;
    }

    @GetMapping("/v1/usage/summary")
    public ResponseEntity<UsageSummaryResponse> summary(
            @RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String authorization,
            @RequestParam("from") Instant from,
            @RequestParam("to") Instant to,
            @RequestParam(value = "model", required = false) String model) {
        if (to.isBefore(from)) {
            throw GatewayException.badRequest("'to' must be after or equal to 'from'");
        }
        if (Duration.between(from, to).compareTo(MAX_RANGE) > 0) {
            throw GatewayException.badRequest("Query range cannot exceed 31 days");
        }

        String rawApiKey = ChatCompletionController.extractBearerToken(authorization);
        ApiKeyAuthStrategy.ApiKeyInfo keyInfo = authStrategy.authenticate(rawApiKey);
        MDC.put(RequestIdMdcFilter.MDC_API_KEY_ID, String.valueOf(keyInfo.id()));

        String normalizedModel = (model != null && !model.isBlank()) ? model.trim() : null;
        List<UsageLogRepository.ModelUsageProjection> rows =
                usageLogRepository.aggregateSummaryByModel(keyInfo.id(), from, to, normalizedModel);

        long totalRequests = 0;
        long cacheHitRequests = 0;
        long cancelledRequests = 0;
        long promptTokens = 0;
        long completionTokens = 0;
        long totalTokens = 0;
        long totalCostMicros = 0;

        List<UsageSummaryResponse.ModelBreakdown> byModel = new java.util.ArrayList<>(rows.size());
        for (UsageLogRepository.ModelUsageProjection row : rows) {
            totalRequests += row.getRequests();
            cacheHitRequests += row.getCacheHitRequests();
            cancelledRequests += row.getCancelledRequests();
            promptTokens += row.getPromptTokens();
            completionTokens += row.getCompletionTokens();
            totalTokens += row.getTotalTokens();
            totalCostMicros += row.getCostMicros();

            byModel.add(new UsageSummaryResponse.ModelBreakdown(
                    row.getModel(),
                    row.getRequests(),
                    row.getTotalTokens(),
                    row.getCostMicros()
            ));
        }

        long remainingCreditMicros = authStrategy.getRemainingCreditMicros(keyInfo.id());

        UsageSummaryResponse body = new UsageSummaryResponse(
                keyInfo.id(),
                new UsageSummaryResponse.Period(from, to),
                totalRequests,
                cacheHitRequests,
                cancelledRequests,
                promptTokens,
                completionTokens,
                totalTokens,
                totalCostMicros,
                remainingCreditMicros,
                byModel
        );

        return ResponseEntity.ok(body);
    }
}
