package limiter

import (
	"context"
	"testing"
	"time"

	"rate-gateway/internal/config"
)

func TestSlidingWindow_Allow(t *testing.T) {
	ctx := context.Background()
	uri := newTestRedisContainer(t)

	tests := []struct {
		name     string
		limit    Limit
		requests int
		want     []bool
	}{
		{
			name:     "burst allowed up to capacity",
			limit:    Limit{Requests: 3, Window: time.Hour},
			requests: 3,
			want:     []bool{true, true, true},
		},
		{
			name:     "requests denied once exhausted",
			limit:    Limit{Requests: 3, Window: time.Hour},
			requests: 4,
			want:     []bool{true, true, true, false},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sw := NewRedis(newTestRedisClient(t, uri))
			for i := 0; i < tt.requests; i++ {
				got, err := sw.Allow(ctx, config.AlgorithmSlidingWindow, tt.name, tt.limit)
				if err != nil {
					t.Fatalf("Allow() error = %v", err)
				}
				if got != tt.want[i] {
					t.Errorf("Allow() call %d = %v, want %v", i, got, tt.want[i])
				}
			}
		})
	}
}

func TestSlidingWindow_WindowSlides(t *testing.T) {
	ctx := context.Background()
	uri := newTestRedisContainer(t)
	sw := NewRedis(newTestRedisClient(t, uri))
	limit := Limit{Requests: 2, Window: 100 * time.Millisecond}

	for i := 0; i < 2; i++ {
		if ok, _ := sw.Allow(ctx, config.AlgorithmSlidingWindow, "key", limit); !ok {
			t.Fatalf("Allow() call %d = false, want true", i)
		}
	}
	if ok, _ := sw.Allow(ctx, config.AlgorithmSlidingWindow, "key", limit); ok {
		t.Fatal("Allow() after exhausting window = true, want false")
	}

	time.Sleep(200 * time.Millisecond)

	if ok, _ := sw.Allow(ctx, config.AlgorithmSlidingWindow, "key", limit); !ok {
		t.Fatal("Allow() after window slides past old entries = false, want true")
	}
}

// burst fires n requests back-to-back against lim and returns how many were allowed.
func burst(t *testing.T, lim Limiter, algorithm config.Algorithm, key string, limit Limit, n int) int {
	t.Helper()
	allowed := 0
	for i := 0; i < n; i++ {
		ok, err := lim.Allow(context.Background(), algorithm, key, limit)
		if err != nil {
			t.Fatalf("Allow() error = %v", err)
		}
		if ok {
			allowed++
		}
	}
	return allowed
}

// Same traffic pattern against both algorithms: burst to capacity, then a
// second burst fired just before the window elapses. Token bucket has
// partially refilled by then and lets extra requests through; sliding
// window log still sees the first burst's timestamps inside the window and
// admits none, matching the accuracy tradeoff documented in slidingwindow.go.
func TestTokenBucketVsSlidingWindow_BurstyTraffic(t *testing.T) {
	uri := newTestRedisContainer(t)
	limit := Limit{Requests: 5, Window: 500 * time.Millisecond}

	lim := NewRedis(newTestRedisClient(t, uri))

	tbFirst := burst(t, lim, config.AlgorithmTokenBucket, "key", limit, limit.Requests)
	swFirst := burst(t, lim, config.AlgorithmSlidingWindow, "key", limit, limit.Requests)
	if tbFirst != limit.Requests || swFirst != limit.Requests {
		t.Fatalf("initial burst: token bucket allowed %d, sliding window allowed %d, want %d each", tbFirst, swFirst, limit.Requests)
	}

	time.Sleep(limit.Window - 100*time.Millisecond)

	tbSecond := burst(t, lim, config.AlgorithmTokenBucket, "key", limit, limit.Requests)
	swSecond := burst(t, lim, config.AlgorithmSlidingWindow, "key", limit, limit.Requests)

	if tbSecond == 0 {
		t.Error("token bucket allowed 0 requests near the window edge, want partial refill to let some through")
	}
	if swSecond != 0 {
		t.Errorf("sliding window allowed %d requests still inside the original window, want 0", swSecond)
	}

	if tbTotal := tbFirst + tbSecond; tbTotal <= limit.Requests {
		t.Errorf("token bucket admitted %d requests within one window duration, want more than the %d limit (burst amplification)", tbTotal, limit.Requests)
	}
	if swTotal := swFirst + swSecond; swTotal != limit.Requests {
		t.Errorf("sliding window admitted %d requests within one window duration, want exactly %d", swTotal, limit.Requests)
	}
}
