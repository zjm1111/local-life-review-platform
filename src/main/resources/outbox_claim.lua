-- Claim one due outbox entry by moving its score forward as a lease.
local ids = redis.call('zrangebyscore', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 1)
if #ids == 0 then return nil end
local id = ids[1]
if redis.call('exists', KEYS[2] .. id) == 0 then
    redis.call('zrem', KEYS[1], id)
    return nil
end
redis.call('zadd', KEYS[1], ARGV[1] + ARGV[2], id)
return id
