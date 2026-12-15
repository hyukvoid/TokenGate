-- KEYS[1]: tg:rl:rpm:{api_key_id}:{epoch_min}
-- ARGV[1]: rpm_limit
-- ARGV[2]: rl_ttl_sec (120)

local cur_rpm = tonumber(redis.call('GET', KEYS[1]) or '0')
local rpm_limit = tonumber(ARGV[1])

if cur_rpm + 1 > rpm_limit then
  return { 4291, cur_rpm }
end

local new_rpm = redis.call('INCRBY', KEYS[1], 1)
if new_rpm == 1 then
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
end

return { 2000, new_rpm }
