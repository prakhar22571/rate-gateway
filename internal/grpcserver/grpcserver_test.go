package grpcserver

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"rate-gateway/api"
	"rate-gateway/internal/config"
	"rate-gateway/internal/limiter"
)

func newTestClient(t *testing.T, cfgYAML string) api.RateLimiterClient {
	t.Helper()

	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(cfgYAML), 0o644); err != nil {
		t.Fatalf("writing config: %v", err)
	}
	watcher, err := config.Watch(path)
	if err != nil {
		t.Fatalf("config.Watch() error = %v", err)
	}
	t.Cleanup(func() { _ = watcher.Close() })

	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	api.RegisterRateLimiterServer(srv, New(watcher, limiter.NewTokenBucket()))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dialing bufconn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return api.NewRateLimiterClient(conn)
}

const testConfig = `
routes:
  - path: /foo
    upstream: http://localhost:8080
    algorithm: token_bucket
    limit: {requests: 1, window: 1h}
`

func TestCheck_AllowsThenDenies(t *testing.T) {
	client := newTestClient(t, testConfig)
	ctx := context.Background()

	resp, err := client.Check(ctx, &api.CheckRequest{Key: "user-1", Route: "/foo"})
	if err != nil {
		t.Fatalf("Check() error = %v", err)
	}
	if !resp.Allowed {
		t.Fatal("first Check() Allowed = false, want true")
	}

	resp, err = client.Check(ctx, &api.CheckRequest{Key: "user-1", Route: "/foo"})
	if err != nil {
		t.Fatalf("Check() error = %v", err)
	}
	if resp.Allowed {
		t.Fatal("second Check() Allowed = true, want false")
	}
	if got := resp.RetryAfter.AsDuration(); got != time.Hour {
		t.Errorf("RetryAfter = %v, want %v", got, time.Hour)
	}
}

func TestCheck_DifferentKeysHaveIndependentLimits(t *testing.T) {
	client := newTestClient(t, testConfig)
	ctx := context.Background()

	for _, key := range []string{"user-1", "user-2"} {
		resp, err := client.Check(ctx, &api.CheckRequest{Key: key, Route: "/foo"})
		if err != nil {
			t.Fatalf("Check() error = %v", err)
		}
		if !resp.Allowed {
			t.Fatalf("Check() for key %q Allowed = false, want true", key)
		}
	}
}

func TestCheck_UnknownRoute(t *testing.T) {
	client := newTestClient(t, testConfig)

	_, err := client.Check(context.Background(), &api.CheckRequest{Key: "user-1", Route: "/bar"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("Check() error = %v, want NotFound", err)
	}
}
