-- KEYS[1]: tg:rl:tpm:{api_key_id}:{reserved_epoch_min}
-- KEYS[2]: tg:apikey:credit:{api_key_id}
-- KEYS[3]: tg:settled:{request_id}
-- ARGV[1]: refund_tokens
-- ARGV[2]: refund_cost_micros
-- ARGV[3]: settled_ttl_sec (300)

local acquired = redis.call('SET', KEYS[3], '1', 'NX', 'EX', tonumber(ARGV[3]))
if not acquired then
  return { 0, 0 }
end

local refund_tokens = tonumber(ARGV[1])
local refund_cost = tonumber(ARGV[2])

if refund_tokens > 0 and redis.call('EXISTS', KEYS[1]) == 1 then
  local cur_tpm = tonumber(redis.call('GET', KEYS[1]) or '0')
  local dec = math.min(cur_tpm, refund_tokens)
  if dec > 0 then
    redis.call('DECRBY', KEYS[1], dec)
  end
end

local new_credit = -1
if refund_cost ~= 0 and redis.call('EXISTS', KEYS[2]) == 1 then
  new_credit = redis.call('INCRBY', KEYS[2], refund_cost)
end

return { 1, new_credit }
