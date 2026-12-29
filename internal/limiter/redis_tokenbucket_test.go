package limiter

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
)

func newTestRedisContainer(t *testing.T) string {
	t.Helper()
	ctx := context.Background()

	container, err := tcredis.Run(ctx, "redis:7-alpine")
	if err != nil {
		t.Fatalf("starting redis container: %v", err)
	}
	t.Cleanup(func() {
		if err := testcontainers.TerminateContainer(container); err != nil {
			t.Errorf("terminating redis container: %v", err)
		}
	})

	uri, err := container.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("getting connection string: %v", err)
	}
	return uri
}

func newTestRedisClient(t *testing.T, uri string) *redis.Client {
	t.Helper()
	opts, err := redis.ParseURL(uri)
	if err != nil {
		t.Fatalf("parsing redis url: %v", err)
	}
	client := redis.NewClient(opts)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestRedisTokenBucket_Allow(t *testing.T) {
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
			rtb, err := NewRedisTokenBucket(ctx, newTestRedisClient(t, uri))
			if err != nil {
				t.Fatalf("NewRedisTokenBucket() error = %v", err)
			}
			for i := 0; i < tt.requests; i++ {
				got, err := rtb.Allow(ctx, tt.name, tt.limit)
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

func TestRedisTokenBucket_Refill(t *testing.T) {
	ctx := context.Background()
	uri := newTestRedisContainer(t)
	rtb, err := NewRedisTokenBucket(ctx, newTestRedisClient(t, uri))
	if err != nil {
		t.Fatalf("NewRedisTokenBucket() error = %v", err)
	}
	limit := Limit{Requests: 2, Window: 100 * time.Millisecond}

	for i := 0; i < 2; i++ {
		if ok, _ := rtb.Allow(ctx, "key", limit); !ok {
			t.Fatalf("Allow() call %d = false, want true", i)
		}
	}
	if ok, _ := rtb.Allow(ctx, "key", limit); ok {
		t.Fatal("Allow() after exhausting bucket = true, want false")
	}

	time.Sleep(200 * time.Millisecond)

	if ok, _ := rtb.Allow(ctx, "key", limit); !ok {
		t.Fatal("Allow() after refill = false, want true")
	}
}

// The script used to take the gateway's clock as ARGV[3], so two gateways one
// second apart minted a second's worth of tokens every time they alternated.
// Allow has no way to fake its clock, so this passes the skewed times directly.
func TestRedisTokenBucket_IgnoresGatewayClockSkew(t *testing.T) {
	ctx := context.Background()
	client := newTestRedisClient(t, newTestRedisContainer(t))
	rtb, err := NewRedisTokenBucket(ctx, client)
	if err != nil {
		t.Fatalf("NewRedisTokenBucket() error = %v", err)
	}

	const capacity, rate = 10, 1.0
	start := time.Now()
	allowed := 0
	for i := 0; i < 200; i++ {
		gatewayNow := time.Now().Add(time.Duration(i%2) * time.Second)
		got, err := client.EvalSha(ctx, rtb.sha, []string{"key"}, capacity, rate, float64(gatewayNow.UnixNano())/1e9).Int()
		if err != nil {
			t.Fatalf("EvalSha() error = %v", err)
		}
		allowed += got
	}

	if limit := capacity + int(time.Since(start).Seconds()*rate) + 1; allowed > limit {
		t.Errorf("allowed = %d, want at most %d", allowed, limit)
	}
}

// Each goroutine gets its own RedisTokenBucket backed by its own client,
// standing in for separate gateway processes sharing one Redis instance.
func TestRedisTokenBucket_ConcurrentAccess(t *testing.T) {
	ctx := context.Background()
	uri := newTestRedisContainer(t)
	limit := Limit{Requests: 50, Window: time.Hour}

	const instances = 5
	buckets := make([]*RedisTokenBucket, instances)
	for i := range buckets {
		rtb, err := NewRedisTokenBucket(ctx, newTestRedisClient(t, uri))
		if err != nil {
			t.Fatalf("NewRedisTokenBucket() error = %v", err)
		}
		buckets[i] = rtb
	}

	var allowed int64
	var wg sync.WaitGroup
	for i := 0; i < 500; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ok, err := buckets[i%instances].Allow(ctx, "shared-key", limit)
			if err != nil {
				t.Errorf("Allow() error = %v", err)
				return
			}
			if ok {
				atomic.AddInt64(&allowed, 1)
			}
		}(i)
	}
	wg.Wait()

	if allowed != int64(limit.Requests) {
		t.Errorf("allowed = %d, want %d", allowed, limit.Requests)
	}
}
