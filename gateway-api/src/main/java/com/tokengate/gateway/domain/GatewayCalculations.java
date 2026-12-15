package com.tokengate.gateway.domain;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

public final class GatewayCalculations {

    private static final HexFormat HEX = HexFormat.of();

    private GatewayCalculations() {
    }

    /**
     * Deterministic prompt token heuristic (SPEC.md 3.1):
     * prompt_tokens = ((total_chars + 3) / 4) + (messages.size() * 4) + 3
     */
    public static int estimatePromptTokens(List<MessagePart> messages) {
        if (messages == null || messages.isEmpty()) {
            return 3;
        }
        int totalChars = 0;
        for (MessagePart msg : messages) {
            if (msg.role() != null) {
                totalChars += msg.role().length();
            }
            if (msg.content() != null) {
                totalChars += msg.content().length();
            }
        }
        return ((totalChars + 3) / 4) + (messages.size() * 4) + 3;
    }

    public static String sha256Hex(String raw) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(raw.getBytes(StandardCharsets.UTF_8));
            return HEX.formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    public record MessagePart(String role, String content) {
    }
}
