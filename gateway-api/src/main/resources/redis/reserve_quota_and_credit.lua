-- KEYS[1]: tg:rl:rpm:{api_key_id}:{epoch_min}
-- KEYS[2]: tg:rl:tpm:{api_key_id}:{epoch_min}
-- KEYS[3]: tg:apikey:credit:{api_key_id}
-- ARGV[1]: rpm_limit
-- ARGV[2]: tpm_limit
-- ARGV[3]: reserved_tokens (prompt_tokens + max_tokens)
-- ARGV[4]: reserved_cost_micros
-- ARGV[5]: rl_ttl_sec (120)

local credit = redis.call('GET', KEYS[3])
if not credit then
  return { -1, 0, 0, 0 }
end
credit = tonumber(credit)

local cur_rpm = tonumber(redis.call('GET', KEYS[1]) or '0')
local cur_tpm = tonumber(redis.call('GET', KEYS[2]) or '0')
local rpm_limit = tonumber(ARGV[1])
local tpm_limit = tonumber(ARGV[2])
local res_tokens = tonumber(ARGV[3])
local res_cost = tonumber(ARGV[4])

if cur_rpm + 1 > rpm_limit then
  return { 4291, cur_rpm, cur_tpm, credit }
end
if cur_tpm + res_tokens > tpm_limit then
  return { 4292, cur_rpm, cur_tpm, credit }
end
if credit < res_cost then
  return { 4020, cur_rpm, cur_tpm, credit }
end

local new_rpm = redis.call('INCRBY', KEYS[1], 1)
if new_rpm == 1 then
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[5]))
end

local new_tpm = redis.call('INCRBY', KEYS[2], res_tokens)
if new_tpm == res_tokens then
  redis.call('EXPIRE', KEYS[2], tonumber(ARGV[5]))
end

local new_credit = redis.call('DECRBY', KEYS[3], res_cost)
return { 2000, new_rpm, new_tpm, new_credit }
