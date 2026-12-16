package com.tokengate.gateway.common.logging;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.security.SecureRandom;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class RequestIdMdcFilter extends OncePerRequestFilter {

    public static final String REQUEST_ID_HEADER = "X-Request-Id";
    public static final String MDC_REQUEST_ID = "request_id";
    public static final String MDC_API_KEY_ID = "api_key_id";

    private static final Logger log = LoggerFactory.getLogger(RequestIdMdcFilter.class);
    private static final SecureRandom RANDOM = new SecureRandom();

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain) throws ServletException, IOException {
        long startNanos = System.nanoTime();
        String incoming = request.getHeader(REQUEST_ID_HEADER);
        String requestId = (incoming != null && !incoming.isBlank() && incoming.length() <= 64)
                ? incoming.trim()
                : generateUuidV7();

        MDC.put(MDC_REQUEST_ID, requestId);
        request.setAttribute(MDC_REQUEST_ID, requestId);
        response.setHeader(REQUEST_ID_HEADER, requestId);

        try {
            filterChain.doFilter(request, response);
        } finally {
            String uri = request.getRequestURI();
            if (uri == null || !uri.startsWith("/actuator")) {
                long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                log.info("HTTP {} {} -> {} ({}ms)", request.getMethod(), uri, response.getStatus(), elapsedMs);
            }
            MDC.remove(MDC_REQUEST_ID);
            MDC.remove(MDC_API_KEY_ID);
        }
    }

    public static String generateUuidV7() {
        long timestampMs = System.currentTimeMillis();
        byte[] randomBytes = new byte[10];
        RANDOM.nextBytes(randomBytes);

        long msb = (timestampMs & 0xFFFFFFFFFFFFL) << 16;
        msb |= 0x7000L; // version 7
        msb |= ((randomBytes[0] & 0x0FL) << 8) | (randomBytes[1] & 0xFFL);

        long lsb = 0x8000000000000000L; // variant RFC 4122
        lsb |= ((long) (randomBytes[2] & 0x3F) << 56);
        lsb |= ((long) (randomBytes[3] & 0xFF) << 48);
        lsb |= ((long) (randomBytes[4] & 0xFF) << 40);
        lsb |= ((long) (randomBytes[5] & 0xFF) << 32);
        lsb |= ((long) (randomBytes[6] & 0xFF) << 24);
        lsb |= ((long) (randomBytes[7] & 0xFF) << 16);
        lsb |= ((long) (randomBytes[8] & 0xFF) << 8);
        lsb |= (randomBytes[9] & 0xFFL);

        return new UUID(msb, lsb).toString();
    }
}
