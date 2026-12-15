-- V2: Seed 1,002 deterministic benchmark API keys
-- Distribution: 2 Hot Keys + 998 Normal Keys + 2 Edge-case Keys = 1,002 total

-- 1. Hot Keys (2) for Phase 1 Row Lock contention tests
INSERT INTO api_keys (key_hash, key_prefix, name, status, rpm_limit, tpm_limit, credit_balance_micros)
VALUES
    (SHA2('tg_bench_hot_01', 256), 'tg_bench_hot_01', 'Hot Benchmark Key 01', 'ACTIVE', 100000, 100000000, 10000000000),
    (SHA2('tg_bench_hot_02', 256), 'tg_bench_hot_02', 'Hot Benchmark Key 02', 'ACTIVE', 100000, 100000000, 10000000000);

-- 2. Normal Distributed Keys (998): tg_bench_user_0001 ~ tg_bench_user_0998
INSERT INTO api_keys (key_hash, key_prefix, name, status, rpm_limit, tpm_limit, credit_balance_micros)
WITH RECURSIVE seq AS (
    SELECT 1 AS n
    UNION ALL
    SELECT n + 1 FROM seq WHERE n < 998
)
SELECT
    SHA2(CONCAT('tg_bench_user_', LPAD(n, 4, '0')), 256),
    CONCAT('tg_bench_user_', LPAD(n, 4, '0')),
    CONCAT('Normal Benchmark Key ', LPAD(n, 4, '0')),
    'ACTIVE',
    6000,
    5000000,
    1000000000
FROM seq;

-- 3. Edge-case Keys (2) for 429 (Rate Limit) and 402 (Insufficient Credit) verification
INSERT INTO api_keys (key_hash, key_prefix, name, status, rpm_limit, tpm_limit, credit_balance_micros)
VALUES
    (SHA2('tg_bench_low_quota', 256), 'tg_bench_low_quota', 'Low Quota Edge Key', 'ACTIVE', 5, 1000, 1000000000),
    (SHA2('tg_bench_zero_credit', 256), 'tg_bench_zero_credit', 'Zero Credit Edge Key', 'ACTIVE', 6000, 5000000, 0);
