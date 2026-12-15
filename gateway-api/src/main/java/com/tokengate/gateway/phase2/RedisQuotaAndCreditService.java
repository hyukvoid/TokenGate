package com.tokengate.gateway.phase2;

import com.tokengate.gateway.api.GatewayException;
import com.tokengate.gateway.domain.ApiKeyEntity;
import com.tokengate.gateway.domain.ApiKeyRepository;
import com.tokengate.gateway.strategy.ApiKeyAuthStrategy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

/**
 * T2-2: Atomic RPM/TPM reservation, credit pre-deduction, and idempotent post-settlement via Redis Lua Scripts.
 * Credit keys (tg:apikey:credit:{api_key_id}) are stored WITHOUT TTL so volatile-lru never evicts balance state.
 */
@Component
@Profile({"phase2", "phase3", "phase4", "phase5"})
public class RedisQuotaAndCreditService {

    private static final Logger log = LoggerFactory.getLogger(RedisQuotaAndCreditService.class);

    private static final String RPM_KEY_PREFIX = "tg:rl:rpm:";
    private static final String TPM_KEY_PREFIX = "tg:rl:tpm:";
    private static final String CREDIT_KEY_PREFIX = "tg:apikey:credit:";
    private static final String SETTLED_KEY_PREFIX = "tg:settled:";
    private static final String CREDIT_LOCK_PREFIX = "tg:lock:hydrate:credit:";

    private static final long RL_TTL_SEC = 120L;
    private static final long SETTLED_TTL_SEC = 300L;
    private static final long LOCK_TTL_MS = 3000L;

    public record Reservation(
            long apiKeyId,
            String requestId,
            long epochMinute,
            int reservedTokens,
            long reservedCostMicros,
            boolean bypassedByFailOpen
    ) {
    }

    public record SettlementResult(
            boolean applied,
            long remainingCreditMicros
    ) {
    }

    private final StringRedisTemplate redisTemplate;
    private final ApiKeyRepository apiKeyRepository;
    private final DefaultRedisScript<List> reserveScript;
    private final DefaultRedisScript<List> settleScript;
    private final DefaultRedisScript<List> consumeRpmScript;
    private final DefaultRedisScript<Long> releaseLockScript;
    private final String failPolicy;

    public RedisQuotaAndCreditService(
            StringRedisTemplate redisTemplate,
            ApiKeyRepository apiKeyRepository,
            @Value("${tokengate.redis.rate-limit-fail-policy:FAIL_CLOSED}") String failPolicy) {
        this.redisTemplate = redisTemplate;
        this.apiKeyRepository = apiKeyRepository;
        this.failPolicy = failPolicy;

        this.reserveScript = loadListScript("redis/reserve_quota_and_credit.lua");
        this.settleScript = loadListScript("redis/settle_quota_and_credit.lua");
        this.consumeRpmScript = loadListScript("redis/consume_rpm_only.lua");

        this.releaseLockScript = new DefaultRedisScript<>();
        this.releaseLockScript.setLocation(new ClassPathResource("redis/release_lock.lua"));
        this.releaseLockScript.setResultType(Long.class);
    }

    public void consumeRpmOnly(ApiKeyAuthStrategy.ApiKeyInfo keyInfo) {
        long epochMin = Instant.now().getEpochSecond() / 60L;
        String rpmKey = RPM_KEY_PREFIX + keyInfo.id() + ":" + epochMin;

        try {
            @SuppressWarnings("unchecked")
            List<Long> res = redisTemplate.execute(
                    consumeRpmScript,
                    List.of(rpmKey),
                    String.valueOf(keyInfo.rpmLimit()),
                    String.valueOf(RL_TTL_SEC));
            if (res == null || res.isEmpty()) {
                handleRedisFailure("Empty Lua response on consume_rpm_only");
                return;
            }
            long code = res.get(0);
            if (code == 4291L) {
                throw GatewayException.rateLimited(
                        "RPM limit exceeded for api_key_id=" + keyInfo.id(), secondsUntilNextMinute());
            }
        } catch (GatewayException ex) {
            throw ex;
        } catch (DataAccessException ex) {
            handleRedisFailure("Redis unavailable during RPM check: " + ex.getMessage());
        }
    }

    public Reservation reserve(
            ApiKeyAuthStrategy.ApiKeyInfo keyInfo,
            String requestId,
            int reservedTokens,
            long reservedCostMicros) {
        long epochMin = Instant.now().getEpochSecond() / 60L;
        String rpmKey = RPM_KEY_PREFIX + keyInfo.id() + ":" + epochMin;
        String tpmKey = TPM_KEY_PREFIX + keyInfo.id() + ":" + epochMin;
        String creditKey = CREDIT_KEY_PREFIX + keyInfo.id();

        try {
            for (int attempt = 0; attempt < 2; attempt++) {
                @SuppressWarnings("unchecked")
                List<Long> res = redisTemplate.execute(
                        reserveScript,
                        List.of(rpmKey, tpmKey, creditKey),
                        String.valueOf(keyInfo.rpmLimit()),
                        String.valueOf(keyInfo.tpmLimit()),
                        String.valueOf(reservedTokens),
                        String.valueOf(reservedCostMicros),
                        String.valueOf(RL_TTL_SEC));

                if (res == null || res.isEmpty()) {
                    handleRedisFailure("Empty Lua response on reserve");
                    return new Reservation(keyInfo.id(), requestId, epochMin, reservedTokens, reservedCostMicros, true);
                }

                long code = res.get(0);
                if (code == 2000L) {
                    return new Reservation(keyInfo.id(), requestId, epochMin, reservedTokens, reservedCostMicros, false);
                }
                if (code == -1L && attempt == 0) {
                    hydrateCreditKey(keyInfo.id(), creditKey);
                    continue;
                }
                if (code == 4291L) {
                    throw GatewayException.rateLimited(
                            "RPM limit exceeded for api_key_id=" + keyInfo.id(), secondsUntilNextMinute());
                }
                if (code == 4292L) {
                    throw GatewayException.rateLimited(
                            "TPM limit exceeded for api_key_id=" + keyInfo.id(), secondsUntilNextMinute());
                }
                if (code == 4020L) {
                    throw GatewayException.insufficientCredit(
                            "Insufficient credit balance for api_key_id=" + keyInfo.id());
                }
                throw GatewayException.serviceUnavailable("Unexpected quota reservation status: " + code, 5L);
            }
            throw GatewayException.serviceUnavailable("Failed to hydrate credit balance for api_key_id=" + keyInfo.id(), 5L);
        } catch (GatewayException ex) {
            throw ex;
        } catch (DataAccessException ex) {
            handleRedisFailure("Redis unavailable during quota reservation: " + ex.getMessage());
            return new Reservation(keyInfo.id(), requestId, epochMin, reservedTokens, reservedCostMicros, true);
        }
    }

    public SettlementResult settle(
            Reservation reservation,
            int actualTokens,
            long actualCostMicros) {
        if (reservation == null || reservation.bypassedByFailOpen()) {
            return new SettlementResult(false, -1L);
        }
        int refundTokens = Math.max(0, reservation.reservedTokens() - actualTokens);
        long refundCostMicros = reservation.reservedCostMicros() - actualCostMicros;

        String tpmKey = TPM_KEY_PREFIX + reservation.apiKeyId() + ":" + reservation.epochMinute();
        String creditKey = CREDIT_KEY_PREFIX + reservation.apiKeyId();
        String settledKey = SETTLED_KEY_PREFIX + reservation.requestId();

        try {
            @SuppressWarnings("unchecked")
            List<Long> res = redisTemplate.execute(
                    settleScript,
                    List.of(tpmKey, creditKey, settledKey),
                    String.valueOf(refundTokens),
                    String.valueOf(refundCostMicros),
                    String.valueOf(SETTLED_TTL_SEC));
            if (res == null || res.size() < 2) {
                return new SettlementResult(false, -1L);
            }
            return new SettlementResult(res.get(0) == 1L, res.get(1));
        } catch (DataAccessException ex) {
            log.warn("Redis settle failed for request_id={}: {}", reservation.requestId(), ex.getMessage());
            return new SettlementResult(false, -1L);
        }
    }

    private void hydrateCreditKey(long apiKeyId, String creditKey) {
        String lockKey = CREDIT_LOCK_PREFIX + apiKeyId;
        String token = UUID.randomUUID().toString();
        Boolean acquired = redisTemplate.opsForValue()
                .setIfAbsent(lockKey, token, Duration.ofMillis(LOCK_TTL_MS));

        if (Boolean.TRUE.equals(acquired)) {
            try {
                if (Boolean.TRUE.equals(redisTemplate.hasKey(creditKey))) {
                    return;
                }
                long dbBalance = apiKeyRepository.findById(apiKeyId)
                        .map(ApiKeyEntity::getCreditBalanceMicros)
                        .orElseThrow(() -> GatewayException.unauthorized("Invalid API key"));
                // No TTL: protected from volatile-lru eviction
                redisTemplate.opsForValue().setIfAbsent(creditKey, String.valueOf(dbBalance));
            } finally {
                try {
                    redisTemplate.execute(releaseLockScript, List.of(lockKey), token);
                } catch (DataAccessException ignored) {
                }
            }
            return;
        }

        // Wait for single-flight hydrator
        for (int i = 0; i < 3; i++) {
            try {
                Thread.sleep(50L);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            }
            if (Boolean.TRUE.equals(redisTemplate.hasKey(creditKey))) {
                return;
            }
        }
        // Final fallback SET NX from DB
        long dbBalance = apiKeyRepository.findById(apiKeyId)
                .map(ApiKeyEntity::getCreditBalanceMicros)
                .orElseThrow(() -> GatewayException.unauthorized("Invalid API key"));
        redisTemplate.opsForValue().setIfAbsent(creditKey, String.valueOf(dbBalance));
    }

    private void handleRedisFailure(String reason) {
        if ("FAIL_OPEN".equalsIgnoreCase(failPolicy)) {
            log.warn("Redis FAIL_OPEN active — bypassing quota check: {}", reason);
            return;
        }
        log.warn("Redis FAIL_CLOSED active — rejecting request with 503: {}", reason);
        throw GatewayException.serviceUnavailable("Rate limit / credit service temporarily unavailable", 5L);
    }

    private static long secondsUntilNextMinute() {
        return Math.max(1L, 60L - (Instant.now().getEpochSecond() % 60L));
    }

    private static DefaultRedisScript<List> loadListScript(String path) {
        DefaultRedisScript<List> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource(path));
        script.setResultType(List.class);
        return script;
    }
}
