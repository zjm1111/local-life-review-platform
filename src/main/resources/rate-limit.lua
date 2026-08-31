-- KEYS[1] = per-user bucket, KEYS[2] = per-voucher bucket
-- ARGV = userCapacity, userRefillPerSecond, voucherCapacity, voucherRefillPerSecond, ttlSeconds
local now = redis.call('TIME')
local nowMs = now[1] * 1000 + math.floor(now[2] / 1000)

local function available(key, capacity, refill)
    local values = redis.call('HMGET', key, 'tokens', 'timestamp')
    local tokens = tonumber(values[1])
    local timestamp = tonumber(values[2])
    if tokens == nil then tokens = capacity end
    if timestamp == nil then timestamp = nowMs end
    tokens = math.min(capacity, tokens + (nowMs - timestamp) / 1000 * refill)
    return tokens
end

local userTokens = available(KEYS[1], tonumber(ARGV[1]), tonumber(ARGV[2]))
if userTokens < 1 then return 1 end
local voucherTokens = available(KEYS[2], tonumber(ARGV[3]), tonumber(ARGV[4]))
if voucherTokens < 1 then return 2 end

redis.call('HSET', KEYS[1], 'tokens', userTokens - 1, 'timestamp', nowMs)
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[5]))
redis.call('HSET', KEYS[2], 'tokens', voucherTokens - 1, 'timestamp', nowMs)
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[5]))
return 0
