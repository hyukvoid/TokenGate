-- V1: TokenGate Core Schema (MySQL 8.4, InnoDB)

CREATE TABLE api_keys (
    id                    BIGINT          NOT NULL AUTO_INCREMENT,
    key_hash              CHAR(64)        NOT NULL COMMENT 'SHA-256 hex of raw API key',
    key_prefix            VARCHAR(24)     NOT NULL COMMENT '디버깅/식별용 접두사',
    name                  VARCHAR(100)    NOT NULL,
    status                VARCHAR(20)     NOT NULL DEFAULT 'ACTIVE' COMMENT 'ACTIVE | SUSPENDED | REVOKED',
    rpm_limit             INT             NOT NULL COMMENT '분당 최대 요청 수',
    tpm_limit             INT             NOT NULL COMMENT '분당 최대 토큰 수 (prompt + completion)',
    credit_balance_micros BIGINT          NOT NULL DEFAULT 0 COMMENT '현재 잔액 (1 USD = 1,000,000 micros)',
    created_at            DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at            DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_api_keys_key_hash (key_hash),
    KEY idx_api_keys_status (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE usage_logs (
    id                 BIGINT          NOT NULL AUTO_INCREMENT,
    request_id         VARCHAR(64)     NOT NULL COMMENT '게이트웨이 발급 UUIDv7 또는 클라이언트 X-Request-Id (멱등성 키)',
    api_key_id         BIGINT          NOT NULL,
    model              VARCHAR(64)     NOT NULL,
    status             VARCHAR(20)     NOT NULL COMMENT 'COMPLETED | CANCELLED | FAILED | CACHE_HIT',
    prompt_tokens      INT             NOT NULL DEFAULT 0,
    completion_tokens  INT             NOT NULL DEFAULT 0,
    total_tokens       INT             NOT NULL DEFAULT 0,
    cost_micros        BIGINT          NOT NULL DEFAULT 0,
    latency_ms         INT             NOT NULL DEFAULT 0 COMMENT '게이트웨이 전체 처리 시간(ms)',
    is_stream          TINYINT(1)      NOT NULL DEFAULT 0 COMMENT '0=JSON, 1=SSE',
    upstream_node      VARCHAR(32)     NOT NULL DEFAULT 'primary' COMMENT 'primary | backup | cache',
    created_at         DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_usage_logs_request_id (request_id),
    KEY idx_usage_logs_apikey_created (api_key_id, created_at),
    KEY idx_usage_logs_apikey_model_created (api_key_id, model, created_at),
    CONSTRAINT fk_usage_logs_api_key FOREIGN KEY (api_key_id) REFERENCES api_keys (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE failed_events (
    id                 BIGINT          NOT NULL AUTO_INCREMENT,
    event_id           VARCHAR(64)     NOT NULL COMMENT 'DLQ 적재 고유 식별자(UUID)',
    topic              VARCHAR(128)    NOT NULL COMMENT '원본 토픽명 (llm.usage.events)',
    partition_no       INT             NOT NULL,
    offset_no          BIGINT          NOT NULL,
    api_key_id         BIGINT          NULL,
    request_id         VARCHAR(64)     NULL,
    payload            JSON            NOT NULL COMMENT '원본 이벤트 JSON 본문',
    error_type         VARCHAR(128)    NOT NULL COMMENT '예외 클래스명 또는 분류 코드',
    error_message      TEXT            NOT NULL,
    retry_count        INT             NOT NULL DEFAULT 0,
    status             VARCHAR(20)     NOT NULL DEFAULT 'PENDING' COMMENT 'PENDING | REPLAYED | DISCARDED',
    created_at         DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    resolved_at        DATETIME(3)     NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_failed_events_event_id (event_id),
    KEY idx_failed_events_status_created (status, created_at),
    KEY idx_failed_events_request_id (request_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
