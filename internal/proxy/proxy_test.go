package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"rate-gateway/internal/config"
	"rate-gateway/internal/limiter"
)

func newTestProxy(t *testing.T, upstreamURL string, limit config.Limit, failureThreshold uint32, cooldown time.Duration) *Proxy {
	t.Helper()

	yamlContent := fmt.Sprintf(`
routes:
  - path: /
    upstream: %s
    algorithm: token_bucket
    limit: {requests: %d, window: %s}
`, upstreamURL, limit.Requests, limit.Window)

	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(yamlContent), 0o644); err != nil {
		t.Fatalf("writing config: %v", err)
	}

	w, err := config.Watch(path)
	if err != nil {
		t.Fatalf("config.Watch() error = %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	return New(w, limiter.NewTokenBucket(), nil, failureThreshold, cooldown)
}

func generousLimit() config.Limit {
	return config.Limit{Requests: 1000, Window: time.Minute}
}

func TestProxy_ForwardsAllowedRequest(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("hello"))
	}))
	defer upstream.Close()

	p := newTestProxy(t, upstream.URL, generousLimit(), 3, time.Minute)

	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if rec.Body.String() != "hello" {
		t.Fatalf("body = %q, want %q", rec.Body.String(), "hello")
	}
}

func TestProxy_DeniedByLimiterReturns429WithRetryAfter(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	limit := config.Limit{Requests: 1, Window: 2 * time.Second}
	p := newTestProxy(t, upstream.URL, limit, 3, time.Minute)

	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("first request status = %d, want %d", rec.Code, http.StatusOK)
	}

	rec = httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want %d", rec.Code, http.StatusTooManyRequests)
	}
	if got := rec.Header().Get("Retry-After"); got != "2" {
		t.Errorf("Retry-After = %q, want %q", got, "2")
	}
}

func TestProxy_BreakerTripsOnConsecutiveFailures(t *testing.T) {
	var hits int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&hits, 1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer upstream.Close()

	const failureThreshold = 3
	p := newTestProxy(t, upstream.URL, generousLimit(), failureThreshold, time.Minute)

	for i := 0; i < failureThreshold; i++ {
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("request %d status = %d, want %d", i, rec.Code, http.StatusInternalServerError)
		}
	}

	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status after tripping = %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}
	if got := atomic.LoadInt64(&hits); got != failureThreshold {
		t.Fatalf("upstream hits = %d, want %d (breaker should skip the call once open)", got, failureThreshold)
	}
}

func newTestBudgetProxy(t *testing.T, upstreamURL string, budgetTokens int) *Proxy {
	t.Helper()
	ctx := context.Background()

	container, err := tcredis.Run(ctx, "redis:7-alpine")
	if err != nil {
		t.Fatalf("starting redis container: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(container) })
	uri, err := container.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("redis connection string: %v", err)
	}
	opts, err := redis.ParseURL(uri)
	if err != nil {
		t.Fatalf("parsing redis url: %v", err)
	}
	redisClient := redis.NewClient(opts)
	t.Cleanup(func() { _ = redisClient.Close() })

	yamlContent := fmt.Sprintf(`
routes:
  - path: /
    upstream: %s
    algorithm: token_bucket
    limit: {requests: 1000, window: 1m}
    token_budget: {tokens: %d, window: 5m}
`, upstreamURL, budgetTokens)
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(yamlContent), 0o644); err != nil {
		t.Fatalf("writing config: %v", err)
	}
	w, err := config.Watch(path)
	if err != nil {
		t.Fatalf("config.Watch() error = %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	return New(w, limiter.NewTokenBucket(), redisClient, 3, time.Minute)
}

// On a token-budget route the proxy buffers the upstream response to inject
// X-Budget-Remaining, so an upstream 5xx must still be flushed back to the
// client rather than leaving the connection hanging.
func TestProxy_BudgetRouteForwardsUpstreamError(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("model backend error"))
	}))
	defer upstream.Close()

	p := newTestBudgetProxy(t, upstream.URL, 1000)

	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", nil))

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadGateway)
	}
	if rec.Body.String() != "model backend error" {
		t.Fatalf("body = %q, want %q", rec.Body.String(), "model backend error")
	}
}

// A reply that costs more than the balance left must still be served (the
// tokens are already spent) but must drain the budget to zero, so the next
// request is denied rather than served for free indefinitely.
func TestProxy_BudgetExhaustionDeniesNextRequest(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"tokens_used": 60}`))
	}))
	defer upstream.Close()

	p := newTestBudgetProxy(t, upstream.URL, 100)

	for i, want := range []string{"40", "0"} {
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200", i, rec.Code)
		}
		if got := rec.Header().Get("X-Budget-Remaining"); got != want {
			t.Fatalf("request %d X-Budget-Remaining = %q, want %q", i, got, want)
		}
	}

	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", nil))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("request after exhaustion status = %d, want %d", rec.Code, http.StatusTooManyRequests)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("denial Content-Type = %q, want application/json", ct)
	}
}

// A streaming (SSE) upstream response is passed through chunk by chunk, and
// the gateway appends its own terminal budget event once it has read
// tokens_used out of the completed stream.
func TestProxy_StreamingBudgetRoute(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		for _, chunk := range []string{
			`data: {"delta":"Hello"}`,
			`data: {"delta":" world"}`,
			`data: {"done":true,"tokens_used":40}`,
		} {
			_, _ = w.Write([]byte(chunk + "\n\n"))
			fl.Flush()
		}
	}))
	defer upstream.Close()

	p := newTestBudgetProxy(t, upstream.URL, 100)

	send := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/", nil)
		req.Header.Set("Accept", "text/event-stream")
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, req)
		return rec
	}

	rec := send()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `data: {"delta":"Hello"}`) || !strings.Contains(body, `data: {"delta":" world"}`) {
		t.Fatalf("stream deltas missing from body:\n%s", body)
	}
	if !strings.Contains(body, `"budget_remaining":60`) || !strings.Contains(body, `"budget_limit":100`) {
		t.Fatalf("terminal budget event missing/wrong in body:\n%s", body)
	}

	if body := send().Body.String(); !strings.Contains(body, `"budget_remaining":20`) {
		t.Fatalf("second request should see budget drawn down to 20:\n%s", body)
	}
}

func TestProxy_BreakerHalfOpensAndClosesAfterCooldown(t *testing.T) {
	var failing atomic.Bool
	failing.Store(true)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failing.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	const failureThreshold = 2
	cooldown := 150 * time.Millisecond
	p := newTestProxy(t, upstream.URL, generousLimit(), failureThreshold, cooldown)

	for i := 0; i < failureThreshold; i++ {
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("request %d status = %d, want %d", i, rec.Code, http.StatusInternalServerError)
		}
	}

	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status after tripping = %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}

	failing.Store(false)
	time.Sleep(cooldown + 50*time.Millisecond)

	rec = httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("half-open trial status = %d, want %d", rec.Code, http.StatusOK)
	}

	rec = httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status after breaker closed = %d, want %d", rec.Code, http.StatusOK)
	}
}
