package com.tokengate.gateway.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.springframework.http.HttpStatus;

public class GatewayException extends RuntimeException {

    private final HttpStatus status;
    private final String code;
    private final String type;
    private final Long retryAfterSeconds;

    public GatewayException(HttpStatus status, String code, String type, String message) {
        this(status, code, type, message, null);
    }

    public GatewayException(
            HttpStatus status,
            String code,
            String type,
            String message,
            Long retryAfterSeconds) {
        super(message);
        this.status = status;
        this.code = code;
        this.type = type;
        this.retryAfterSeconds = retryAfterSeconds;
    }

    public HttpStatus getStatus() {
        return status;
    }

    public String getCode() {
        return code;
    }

    public String getType() {
        return type;
    }

    public Long getRetryAfterSeconds() {
        return retryAfterSeconds;
    }

    public static GatewayException badRequest(String message) {
        return new GatewayException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "invalid_request_error", message);
    }

    public static GatewayException conflict(String message) {
        return new GatewayException(HttpStatus.CONFLICT, "IDEMPOTENCY_CONFLICT", "idempotency_error", message);
    }

    public static GatewayException unauthorized(String message) {
        return new GatewayException(HttpStatus.UNAUTHORIZED, "INVALID_API_KEY", "authentication_error", message);
    }

    public static GatewayException insufficientCredit(String message) {
        return new GatewayException(HttpStatus.PAYMENT_REQUIRED, "INSUFFICIENT_CREDIT", "billing_error", message);
    }

    public static GatewayException rateLimited(String message, long retryAfterSeconds) {
        return new GatewayException(
                HttpStatus.TOO_MANY_REQUESTS, "RATE_LIMIT_EXCEEDED", "rate_limit_error", message, retryAfterSeconds);
    }

    public static GatewayException badGateway(String message) {
        return new GatewayException(HttpStatus.BAD_GATEWAY, "UPSTREAM_BAD_GATEWAY", "upstream_error", message);
    }

    public static GatewayException serviceUnavailable(String message, long retryAfterSeconds) {
        return new GatewayException(
                HttpStatus.SERVICE_UNAVAILABLE, "SERVICE_UNAVAILABLE", "service_error", message, retryAfterSeconds);
    }

    public static GatewayException gatewayTimeout(String message) {
        return new GatewayException(HttpStatus.GATEWAY_TIMEOUT, "UPSTREAM_TIMEOUT", "upstream_error", message);
    }

    public record ErrorEnvelope(ErrorBody error) {
    }

    public record ErrorBody(
            String code,
            String type,
            String message,
            @JsonProperty("request_id") String requestId
    ) {
    }
}
