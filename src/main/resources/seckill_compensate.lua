-- Compensate only once: a successful SREM proves this order's reservation still exists.
local stockKey = 'seckill:stock:' .. ARGV[1]
local orderKey = 'seckill:order:' .. ARGV[1]
if redis.call('SREM', orderKey, ARGV[2]) == 1 then
    redis.call('INCRBY', stockKey, 1)
    return 1
end
return 0
