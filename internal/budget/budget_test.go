package budget

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"rate-gateway/internal/config"
)

func newTestRedisClient(t *testing.T) *redis.Client {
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
	opts, err := redis.ParseURL(uri)
	if err != nil {
		t.Fatalf("parsing redis url: %v", err)
	}
	client := redis.NewClient(opts)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestBudget_SpendWithinBudget(t *testing.T) {
	ctx := context.Background()
	client := newTestRedisClient(t)
	budget := config.TokenBudget{Tokens: 100, Window: time.Hour}

	remaining, err := Spend(ctx, client, "key", budget, 30)
	if err != nil {
		t.Fatalf("Spend() error = %v", err)
	}
	if remaining != 70 {
		t.Fatalf("Spend() remaining = %d, want 70", remaining)
	}

	remaining, err = Spend(ctx, client, "key", budget, 20)
	if err != nil {
		t.Fatalf("Spend() error = %v", err)
	}
	if remaining != 50 {
		t.Fatalf("Spend() remaining = %d, want 50", remaining)
	}

	got, err := Remaining(ctx, client, "key", budget)
	if err != nil {
		t.Fatalf("Remaining() error = %v", err)
	}
	if got != 50 {
		t.Fatalf("Remaining() = %d, want 50", got)
	}
}

func TestBudget_SpendExceedingBudget(t *testing.T) {
	ctx := context.Background()
	client := newTestRedisClient(t)
	budget := config.TokenBudget{Tokens: 100, Window: time.Hour}

	if _, err := Spend(ctx, client, "key", budget, 80); err != nil {
		t.Fatalf("Spend() error = %v", err)
	}

	remaining, err := Spend(ctx, client, "key", budget, 30)
	if err != nil {
		t.Fatalf("Spend() error = %v", err)
	}
	if remaining != 0 {
		t.Fatalf("Spend() remaining = %d, want 0 (over-spend drains the balance)", remaining)
	}

	got, err := Remaining(ctx, client, "key", budget)
	if err != nil {
		t.Fatalf("Remaining() error = %v", err)
	}
	if got != 0 {
		t.Fatalf("Remaining() = %d after over-spend, want 0", got)
	}
}

func TestBudget_WindowRolloverResetsBudget(t *testing.T) {
	ctx := context.Background()
	client := newTestRedisClient(t)
	budget := config.TokenBudget{Tokens: 100, Window: 100 * time.Millisecond}

	if _, err := Spend(ctx, client, "key", budget, 100); err != nil {
		t.Fatalf("Spend() error = %v", err)
	}
	if remaining, err := Remaining(ctx, client, "key", budget); err != nil || remaining != 0 {
		t.Fatalf("Remaining() = %d, %v, want 0 once exhausted", remaining, err)
	}

	time.Sleep(200 * time.Millisecond)

	remaining, err := Spend(ctx, client, "key", budget, 10)
	if err != nil {
		t.Fatalf("Spend() after rollover error = %v", err)
	}
	if remaining != 90 {
		t.Fatalf("Spend() after rollover remaining = %d, want 90 (window reset to 100)", remaining)
	}
}
