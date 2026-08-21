package limiter

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog/log"
)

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
const slidingWindowScript = `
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
`

type SlidingWindow struct {
	client *redis.Client
	sha    string
}

func NewSlidingWindow(ctx context.Context, client *redis.Client) (*SlidingWindow, error) {
	sha, err := client.ScriptLoad(ctx, slidingWindowScript).Result()
	if err != nil {
		return nil, fmt.Errorf("loading sliding window script: %w", err)
	}
	return &SlidingWindow{client: client, sha: sha}, nil
}

func (s *SlidingWindow) Allow(ctx context.Context, key string, limit Limit) (bool, error) {
	res, err := s.client.EvalSha(ctx, s.sha, []string{key}, limit.Requests, limit.Window.Microseconds()).Result()
	if err != nil {
		log.Error().Err(err).Str("key", key).Msg("sliding window: evaluating script")
		return false, fmt.Errorf("evaluating sliding window script: %w", err)
	}

	allowed, ok := res.(int64)
	if !ok {
		return false, fmt.Errorf("unexpected script result type %T", res)
	}
	return allowed == 1, nil
}

func (s *SlidingWindow) Reset(ctx context.Context, key string) error {
	return s.client.Del(ctx, key).Err()
}
