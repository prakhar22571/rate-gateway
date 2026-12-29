package limiter

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"rate-gateway/internal/config"
)

func TestTokenBucket_Allow(t *testing.T) {
	ctx := context.Background()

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
			tb := NewTokenBucket()
			for i := 0; i < tt.requests; i++ {
				got, err := tb.Allow(ctx, config.AlgorithmTokenBucket, "key", tt.limit)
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

func TestTokenBucket_Refill(t *testing.T) {
	ctx := context.Background()
	tb := NewTokenBucket()
	limit := Limit{Requests: 2, Window: 100 * time.Millisecond}

	for i := 0; i < 2; i++ {
		if ok, _ := tb.Allow(ctx, config.AlgorithmTokenBucket, "key", limit); !ok {
			t.Fatalf("Allow() call %d = false, want true", i)
		}
	}
	if ok, _ := tb.Allow(ctx, config.AlgorithmTokenBucket, "key", limit); ok {
		t.Fatal("Allow() after exhausting bucket = true, want false")
	}

	time.Sleep(100 * time.Millisecond)

	if ok, _ := tb.Allow(ctx, config.AlgorithmTokenBucket, "key", limit); !ok {
		t.Fatal("Allow() after refill = false, want true")
	}
}

func TestTokenBucket_ConcurrentAccess(t *testing.T) {
	ctx := context.Background()
	tb := NewTokenBucket()
	limit := Limit{Requests: 50, Window: time.Hour}

	var allowed int64
	var wg sync.WaitGroup
	for i := 0; i < 500; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if ok, err := tb.Allow(ctx, config.AlgorithmTokenBucket, "key", limit); err != nil {
				t.Errorf("Allow() error = %v", err)
			} else if ok {
				atomic.AddInt64(&allowed, 1)
			}
		}()
	}
	wg.Wait()

	if allowed != int64(limit.Requests) {
		t.Errorf("allowed = %d, want %d", allowed, limit.Requests)
	}
}
