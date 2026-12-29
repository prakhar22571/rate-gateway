package limiter

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog/log"
)

// KEYS[1] key, ARGV[1] capacity, ARGV[2] refill rate (tokens/sec).
// Reads state, computes refill, checks and decrements in one round trip so
// concurrent gateway instances can't race between check and update. The time
// comes from Redis because skew between gateway clocks would count as elapsed
// time and refill the bucket whenever a fast gateway follows a slow one.
const tokenBucketScript = `
local tokens = tonumber(redis.call("HGET", KEYS[1], "tokens"))
local ts = tonumber(redis.call("HGET", KEYS[1], "ts"))
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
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
`

type RedisTokenBucket struct {
	client *redis.Client
	sha    string
}

func NewRedisTokenBucket(ctx context.Context, client *redis.Client) (*RedisTokenBucket, error) {
	sha, err := client.ScriptLoad(ctx, tokenBucketScript).Result()
	if err != nil {
		return nil, fmt.Errorf("loading token bucket script: %w", err)
	}
	return &RedisTokenBucket{client: client, sha: sha}, nil
}

func (r *RedisTokenBucket) Allow(ctx context.Context, key string, limit Limit) (bool, error) {
	rate := float64(limit.Requests) / limit.Window.Seconds()

	res, err := r.client.EvalSha(ctx, r.sha, []string{key}, limit.Requests, rate).Result()
	if err != nil {
		log.Error().Err(err).Str("key", key).Msg("redis token bucket: evaluating script")
		return false, fmt.Errorf("evaluating token bucket script: %w", err)
	}

	allowed, ok := res.(int64)
	if !ok {
		return false, fmt.Errorf("unexpected script result type %T", res)
	}
	return allowed == 1, nil
}

func (r *RedisTokenBucket) Reset(ctx context.Context, key string) error {
	return r.client.Del(ctx, key).Err()
}
