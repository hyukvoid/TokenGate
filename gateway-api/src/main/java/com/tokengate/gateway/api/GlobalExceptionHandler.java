package com.tokengate.gateway.api;

import com.tokengate.gateway.common.logging.RequestIdMdcFilter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(GatewayException.class)
    public ResponseEntity<GatewayException.ErrorEnvelope> handleGatewayException(GatewayException ex) {
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(ex.getStatus())
                .contentType(MediaType.APPLICATION_JSON);
        if (ex.getRetryAfterSeconds() != null && ex.getRetryAfterSeconds() > 0) {
            builder.header(HttpHeaders.RETRY_AFTER, String.valueOf(ex.getRetryAfterSeconds()));
        }
        return builder.body(envelope(ex.getCode(), ex.getType(), ex.getMessage()));
    }

    @ExceptionHandler({
            MethodArgumentNotValidException.class,
            HttpMessageNotReadableException.class,
            MissingServletRequestParameterException.class,
            MethodArgumentTypeMismatchException.class
    })
    public ResponseEntity<GatewayException.ErrorEnvelope> handleBadRequest(Exception ex) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(envelope("INVALID_REQUEST", "invalid_request_error", ex.getMessage()));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<GatewayException.ErrorEnvelope> handleUnexpected(Exception ex) {
        log.error("Unhandled gateway exception", ex);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(envelope("INTERNAL_ERROR", "server_error", "Internal server error"));
    }

    private static GatewayException.ErrorEnvelope envelope(String code, String type, String message) {
        String requestId = MDC.get(RequestIdMdcFilter.MDC_REQUEST_ID);
        return new GatewayException.ErrorEnvelope(
                new GatewayException.ErrorBody(code, type, message, requestId != null ? requestId : ""));
    }
}
