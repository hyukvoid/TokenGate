package com.tokengate.gateway.domain;

import java.util.Map;
import java.util.Optional;

public enum ModelPricing {
    GPT_4O_MINI_MOCK("gpt-4o-mini-mock", 150_000L, 600_000L),
    GPT_4O_MOCK("gpt-4o-mock", 2_500_000L, 10_000_000L);

    private static final long ONE_MILLION = 1_000_000L;
    private static final Map<String, ModelPricing> BY_NAME = Map.of(
            GPT_4O_MINI_MOCK.modelName, GPT_4O_MINI_MOCK,
            GPT_4O_MOCK.modelName, GPT_4O_MOCK
    );

    private final String modelName;
    private final long inputPricePer1mMicros;
    private final long outputPricePer1mMicros;

    ModelPricing(String modelName, long inputPricePer1mMicros, long outputPricePer1mMicros) {
        this.modelName = modelName;
        this.inputPricePer1mMicros = inputPricePer1mMicros;
        this.outputPricePer1mMicros = outputPricePer1mMicros;
    }

    public static Optional<ModelPricing> findByName(String model) {
        if (model == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(BY_NAME.get(model));
    }

    public String getModelName() {
        return modelName;
    }

    public long calculateCostMicros(int promptTokens, int completionTokens) {
        long inputCost = ceilDivMicros(promptTokens, inputPricePer1mMicros);
        long outputCost = ceilDivMicros(completionTokens, outputPricePer1mMicros);
        return inputCost + outputCost;
    }

    private static long ceilDivMicros(int tokens, long pricePer1mMicros) {
        if (tokens <= 0) {
            return 0L;
        }
        return ((long) tokens * pricePer1mMicros + (ONE_MILLION - 1)) / ONE_MILLION;
    }
}
