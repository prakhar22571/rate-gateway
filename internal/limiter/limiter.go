package limiter

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"rate-gateway/internal/config"
)

type Limit struct {
	Requests int
	Window   time.Duration
}

type Limiter interface {
	Allow(ctx context.Context, key string, limit Limit) (bool, error)
	Reset(ctx context.Context, key string) error
}

// New picks the backing implementation per route's configured algorithm
// instead of hardcoding one, so different routes can trade off accuracy
// against memory per their own traffic shape.
func New(ctx context.Context, client *redis.Client, algorithm config.Algorithm) (Limiter, error) {
	switch algorithm {
	case config.AlgorithmTokenBucket:
		return NewRedisTokenBucket(ctx, client)
	case config.AlgorithmSlidingWindow:
		return NewSlidingWindow(ctx, client)
	default:
		return nil, fmt.Errorf("unknown rate limit algorithm: %q", algorithm)
	}
}
