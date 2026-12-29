package limiter

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog/log"

	"rate-gateway/internal/config"
)

type Limit = config.Limit

type Limiter interface {
	Allow(ctx context.Context, algorithm config.Algorithm, key string, limit Limit) (bool, error)
}

var scripts = map[config.Algorithm]*redis.Script{
	config.AlgorithmTokenBucket:   tokenBucketScript,
	config.AlgorithmSlidingWindow: slidingWindowScript,
}

type Redis struct {
	client *redis.Client
}

func NewRedis(client *redis.Client) *Redis {
	return &Redis{client: client}
}

// The algorithm is part of the Redis key because the two store different
// types: hot-reloading a route from one to the other would otherwise fail
// with WRONGTYPE until the old key expired.
func (r *Redis) Allow(ctx context.Context, algorithm config.Algorithm, key string, limit Limit) (bool, error) {
	allowed, err := scripts[algorithm].Run(ctx, r.client, []string{string(algorithm) + ":" + key},
		limit.Requests, limit.Window.Microseconds()).Bool()
	if err != nil {
		log.Error().Err(err).Str("key", key).Msg("evaluating rate limit script")
		return false, fmt.Errorf("evaluating %s script: %w", algorithm, err)
	}
	return allowed, nil
}
