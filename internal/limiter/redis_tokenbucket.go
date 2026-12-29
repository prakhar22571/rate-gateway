package limiter

import "github.com/redis/go-redis/v9"

// KEYS[1] key, ARGV[1] capacity, ARGV[2] window in microseconds.
// Reads state, computes refill, checks and decrements in one round trip so
// concurrent gateway instances can't race between check and update. The time
// comes from Redis because skew between gateway clocks would count as elapsed
// time and refill the bucket whenever a fast gateway follows a slow one.
var tokenBucketScript = redis.NewScript(`
local tokens = tonumber(redis.call("HGET", KEYS[1], "tokens"))
local ts = tonumber(redis.call("HGET", KEYS[1], "ts"))
local capacity = tonumber(ARGV[1])
local rate = capacity * 1000000 / tonumber(ARGV[2])
local time = redis.call("TIME")
local now = tonumber(time[1]) + tonumber(time[2]) / 1000000

if tokens == nil then
	tokens = capacity
	ts = now
end

tokens = math.min(capacity, tokens + math.max(0, now - ts) * rate)

local allowed = 0
if tokens >= 1 then
	tokens = tokens - 1
	allowed = 1
end

redis.call("HSET", KEYS[1], "tokens", tokens, "ts", now)
redis.call("EXPIRE", KEYS[1], math.ceil(capacity / rate) * 2)

return allowed
`)
