package limiter

import "github.com/redis/go-redis/v9"

// Sliding window log is more accurate than token bucket under bursty
// traffic: it stores every request's timestamp and counts exactly how many
// fall in the trailing window, so no window boundary can ever admit more
// than the limit. Token bucket refills while idle, so a client can spend
// a full bucket at the end of one window and another full bucket right
// after refill starts, letting close to 2x the limit through in a short
// span. The tradeoff is memory: O(1) state per key for token bucket vs.
// O(requests-per-window) sorted-set entries here.
//
// KEYS[1] key, ARGV[1] limit, ARGV[2] window in microseconds. The member
// needs a random suffix because two requests landing in the same
// microsecond would otherwise collide on ZADD's member and be counted once.
var slidingWindowScript = redis.NewScript(`
local now = redis.call("TIME")
local now_us = tonumber(now[1]) * 1000000 + tonumber(now[2])
local window_us = tonumber(ARGV[2])
redis.call("ZREMRANGEBYSCORE", KEYS[1], 0, now_us - window_us)

local count = redis.call("ZCARD", KEYS[1])
local limit = tonumber(ARGV[1])

if count < limit then
	redis.call("ZADD", KEYS[1], now_us, now_us .. "-" .. math.random(1000000000))
	redis.call("PEXPIRE", KEYS[1], math.ceil(window_us / 1000))
	return 1
end

return 0
`)
