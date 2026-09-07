package budget

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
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
	b, err := New(ctx, newTestRedisClient(t), 100, time.Hour)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	remaining, err := b.Spend(ctx, "key", 30)
	if err != nil {
		t.Fatalf("Spend() error = %v", err)
	}
	if remaining != 70 {
		t.Fatalf("Spend() remaining = %d, want 70", remaining)
	}

	remaining, err = b.Spend(ctx, "key", 20)
	if err != nil {
		t.Fatalf("Spend() error = %v", err)
	}
	if remaining != 50 {
		t.Fatalf("Spend() remaining = %d, want 50", remaining)
	}

	got, err := b.Remaining(ctx, "key")
	if err != nil {
		t.Fatalf("Remaining() error = %v", err)
	}
	if got != 50 {
		t.Fatalf("Remaining() = %d, want 50", got)
	}
}

func TestBudget_SpendExceedingBudget(t *testing.T) {
	ctx := context.Background()
	b, err := New(ctx, newTestRedisClient(t), 100, time.Hour)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	if _, err := b.Spend(ctx, "key", 80); err != nil {
		t.Fatalf("Spend() error = %v", err)
	}

	remaining, err := b.Spend(ctx, "key", 30)
	if !errors.Is(err, ErrExceeded) {
		t.Fatalf("Spend() error = %v, want ErrExceeded", err)
	}
	if remaining != 0 {
		t.Fatalf("Spend() remaining = %d, want 0 (over-spend drains the balance)", remaining)
	}

	got, err := b.Remaining(ctx, "key")
	if err != nil {
		t.Fatalf("Remaining() error = %v", err)
	}
	if got != 0 {
		t.Fatalf("Remaining() = %d after over-spend, want 0", got)
	}
}

func TestBudget_WindowRolloverResetsBudget(t *testing.T) {
	ctx := context.Background()
	b, err := New(ctx, newTestRedisClient(t), 100, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	if _, err := b.Spend(ctx, "key", 100); err != nil {
		t.Fatalf("Spend() error = %v", err)
	}
	if _, err := b.Spend(ctx, "key", 1); !errors.Is(err, ErrExceeded) {
		t.Fatalf("Spend() error = %v, want ErrExceeded once exhausted", err)
	}

	time.Sleep(200 * time.Millisecond)

	remaining, err := b.Spend(ctx, "key", 10)
	if err != nil {
		t.Fatalf("Spend() after rollover error = %v", err)
	}
	if remaining != 90 {
		t.Fatalf("Spend() after rollover remaining = %d, want 90 (window reset to 100)", remaining)
	}
}
