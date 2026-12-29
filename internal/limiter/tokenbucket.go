package limiter

import (
	"context"
	"sync"
	"time"

	"rate-gateway/internal/config"
)

type TokenBucket struct {
	mu      sync.Mutex
	buckets map[string]*bucket
}

type bucket struct {
	tokens     float64
	lastRefill time.Time
}

func NewTokenBucket() *TokenBucket {
	return &TokenBucket{buckets: make(map[string]*bucket)}
}

func (tb *TokenBucket) Allow(_ context.Context, _ config.Algorithm, key string, limit Limit) (bool, error) {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	now := time.Now()
	b, ok := tb.buckets[key]
	if !ok {
		b = &bucket{tokens: float64(limit.Requests), lastRefill: now}
		tb.buckets[key] = b
	} else {
		rate := float64(limit.Requests) / limit.Window.Seconds()
		b.tokens += now.Sub(b.lastRefill).Seconds() * rate
		if b.tokens > float64(limit.Requests) {
			b.tokens = float64(limit.Requests)
		}
		b.lastRefill = now
	}

	if b.tokens < 1 {
		return false, nil
	}
	b.tokens--
	return true, nil
}
