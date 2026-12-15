-- Token bucket, run atomically inside Redis.
-- KEYS[1] = bucket key (one per API key)
-- ARGV[1] = capacity (max tokens), ARGV[2] = refill rate (tokens per second), ARGV[3] = cost
-- Returns {allowed (1/0), tokens left, seconds until enough tokens}

local capacity = tonumber(ARGV[1])
local rate     = tonumber(ARGV[2])
local cost     = tonumber(ARGV[3])

-- Use Redis's clock, not each gateway's clock, so all instances agree.
local t   = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local data   = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts     = tonumber(data[2])
if tokens == nil then          -- first request for this key: start with a full bucket
  tokens = capacity
  ts = now
end

-- Refill for the time that passed, but never above capacity.
local elapsed = math.max(0, now - ts)
tokens = math.min(capacity, tokens + elapsed * rate)

local allowed = 0
local retry_after = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_after = (cost - tokens) / rate
end

redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
-- Forget idle buckets: after this long a bucket would be full again anyway.
redis.call('EXPIRE', KEYS[1], math.ceil(capacity / rate) * 2)

-- Redis turns Lua numbers into integers (0.75 -> 0), so send decimals as strings.
return {allowed, tostring(tokens), tostring(retry_after)}
