package com.tokengate.gateway.phase1;

import com.tokengate.gateway.api.GatewayException;
import com.tokengate.gateway.domain.ApiKeyEntity;
import com.tokengate.gateway.domain.ApiKeyRepository;
import com.tokengate.gateway.domain.GatewayCalculations;
import com.tokengate.gateway.strategy.ApiKeyAuthStrategy;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@Profile({"phase1", "default"})
public class Phase1RdbApiKeyAuthStrategy implements ApiKeyAuthStrategy {

    private final ApiKeyRepository apiKeyRepository;

    public Phase1RdbApiKeyAuthStrategy(ApiKeyRepository apiKeyRepository) {
        this.apiKeyRepository = apiKeyRepository;
    }

    @Override
    @Transactional(readOnly = true)
    public ApiKeyInfo authenticate(String rawApiKey) {
        if (rawApiKey == null || rawApiKey.isBlank()) {
            throw GatewayException.unauthorized("Missing API key");
        }
        String keyHash = GatewayCalculations.sha256Hex(rawApiKey);
        ApiKeyEntity entity = apiKeyRepository.findByKeyHash(keyHash)
                .orElseThrow(() -> GatewayException.unauthorized("Invalid API key"));
        if (!entity.isActive()) {
            throw GatewayException.unauthorized("API key is not active");
        }
        return new ApiKeyInfo(
                entity.getId(),
                entity.getKeyHash(),
                entity.getKeyPrefix(),
                entity.getStatus(),
                entity.getRpmLimit(),
                entity.getTpmLimit()
        );
    }

    @Override
    @Transactional(readOnly = true)
    public long getRemainingCreditMicros(long apiKeyId) {
        return apiKeyRepository.findById(apiKeyId)
                .map(ApiKeyEntity::getCreditBalanceMicros)
                .orElse(0L);
    }
}
