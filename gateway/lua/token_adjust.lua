-- Adjust a token bucket after the real cost is known.
-- KEYS[1] = bucket key
-- ARGV[1] = capacity, ARGV[2] = refill rate (tokens per second), ARGV[3] = delta
--   delta < 0 : refund (we reserved more than was used)
--   delta > 0 : extra charge (the request used more than we reserved); the bucket may go
--               below zero, which simply makes the next requests wait longer
-- Returns the tokens left.

local capacity = tonumber(ARGV[1])
local rate     = tonumber(ARGV[2])
local delta    = tonumber(ARGV[3])

local t   = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local data   = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts     = tonumber(data[2])
if tokens == nil then
  tokens = capacity
  ts = now
end

local elapsed = math.max(0, now - ts)
tokens = math.min(capacity, tokens + elapsed * rate)
tokens = math.min(capacity, tokens - delta)

redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('EXPIRE', KEYS[1], math.ceil(capacity / rate) * 2)

return tostring(tokens)
