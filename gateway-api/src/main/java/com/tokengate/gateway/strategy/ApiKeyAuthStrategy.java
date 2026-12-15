package com.tokengate.gateway.strategy;

public interface ApiKeyAuthStrategy {

    ApiKeyInfo authenticate(String rawApiKey);

    long getRemainingCreditMicros(long apiKeyId);

    record ApiKeyInfo(
            long id,
            String keyHash,
            String keyPrefix,
            String status,
            int rpmLimit,
            int tpmLimit
    ) {
    }
}
