package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeConfig(t *testing.T, dir, content string) string {
	t.Helper()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("writing config: %v", err)
	}
	return path
}

func TestLoad_ValidationFailures(t *testing.T) {
	tests := []struct {
		name string
		yaml string
	}{
		{
			name: "unknown algorithm",
			yaml: `
routes:
  - path: /foo
    upstream: http://localhost:8080
    algorithm: leaky_bucket
    limit: {requests: 10, window: 1s}
`,
		},
		{
			name: "zero requests",
			yaml: `
routes:
  - path: /foo
    upstream: http://localhost:8080
    algorithm: token_bucket
    limit: {requests: 0, window: 1s}
`,
		},
		{
			name: "negative requests",
			yaml: `
routes:
  - path: /foo
    upstream: http://localhost:8080
    algorithm: token_bucket
    limit: {requests: -5, window: 1s}
`,
		},
		{
			name: "zero window",
			yaml: `
routes:
  - path: /foo
    upstream: http://localhost:8080
    algorithm: token_bucket
    limit: {requests: 10, window: 0s}
`,
		},
		{
			name: "negative window",
			yaml: `
routes:
  - path: /foo
    upstream: http://localhost:8080
    algorithm: token_bucket
    limit: {requests: 10, window: -1s}
`,
		},
		{
			name: "missing upstream",
			yaml: `
routes:
  - path: /foo
    algorithm: token_bucket
    limit: {requests: 10, window: 1s}
`,
		},
		{
			name: "invalid upstream URL",
			yaml: `
routes:
  - path: /foo
    upstream: "://not-a-url"
    algorithm: token_bucket
    limit: {requests: 10, window: 1s}
`,
		},
		{
			name: "invalid per-API-key limit",
			yaml: `
routes:
  - path: /foo
    upstream: http://localhost:8080
    algorithm: token_bucket
    limit: {requests: 10, window: 1s}
    api_key_limits:
      premium: {requests: 0, window: 1s}
`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeConfig(t, t.TempDir(), tt.yaml)
			if _, err := Load(path); err == nil {
				t.Fatal("Load() error = nil, want error")
			}
		})
	}
}

func TestLoad_Valid(t *testing.T) {
	yamlContent := `
routes:
  - path: /foo
    upstream: http://localhost:8080
    algorithm: token_bucket
    limit: {requests: 10, window: 1s}
    api_key_limits:
      premium: {requests: 100, window: 1s}
  - path: /bar
    upstream: http://localhost:9090
    algorithm: sliding_window
    limit: {requests: 5, window: 500ms}
`
	path := writeConfig(t, t.TempDir(), yamlContent)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if len(cfg.Routes) != 2 {
		t.Fatalf("len(Routes) = %d, want 2", len(cfg.Routes))
	}

	foo := cfg.Routes[0]
	if foo.Upstream != "http://localhost:8080" || foo.Algorithm != AlgorithmTokenBucket ||
		foo.Limit.Requests != 10 || foo.Limit.Window != time.Second {
		t.Errorf("unexpected route %+v", foo)
	}
	if got := foo.APIKeyLimits["premium"]; got.Requests != 100 || got.Window != time.Second {
		t.Errorf("unexpected api_key_limits[premium] = %+v", got)
	}

	bar := cfg.Routes[1]
	if bar.Algorithm != AlgorithmSlidingWindow || bar.Limit.Window != 500*time.Millisecond {
		t.Errorf("unexpected route %+v", bar)
	}
}

const initialWatchConfig = `
routes:
  - path: /foo
    upstream: http://localhost:8080
    algorithm: token_bucket
    limit: {requests: 10, window: 1s}
`

func TestWatcher_ReloadChangesBehavior(t *testing.T) {
	path := writeConfig(t, t.TempDir(), initialWatchConfig)

	w, err := Watch(path)
	if err != nil {
		t.Fatalf("Watch() error = %v", err)
	}
	defer func() { _ = w.Close() }()

	if got := w.Current().Routes[0].Limit.Requests; got != 10 {
		t.Fatalf("initial Requests = %d, want 10", got)
	}

	// fsnotify's directory watch can be armed asynchronously on some
	// platforms; a write immediately after Watch() returns can be missed.
	time.Sleep(100 * time.Millisecond)

	updated := `
routes:
  - path: /foo
    upstream: http://localhost:8080
    algorithm: token_bucket
    limit: {requests: 50, window: 1s}
`
	if err := os.WriteFile(path, []byte(updated), 0o644); err != nil {
		t.Fatalf("writing updated config: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if w.Current().Routes[0].Limit.Requests == 50 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("Current().Routes[0].Limit.Requests = %d after reload, want 50", w.Current().Routes[0].Limit.Requests)
}

func TestWatcher_InvalidReloadKeepsLastGoodConfig(t *testing.T) {
	path := writeConfig(t, t.TempDir(), initialWatchConfig)

	w, err := Watch(path)
	if err != nil {
		t.Fatalf("Watch() error = %v", err)
	}
	defer func() { _ = w.Close() }()

	time.Sleep(100 * time.Millisecond)

	if err := os.WriteFile(path, []byte("routes:\n  - path: /foo\n"), 0o644); err != nil {
		t.Fatalf("writing invalid config: %v", err)
	}

	// Give the watcher time to observe and reject the bad write, then
	// confirm the last-good config is still what's served.
	time.Sleep(300 * time.Millisecond)

	if got := w.Current().Routes[0].Limit.Requests; got != 10 {
		t.Fatalf("Current().Routes[0].Limit.Requests = %d after invalid reload, want unchanged 10", got)
	}
}

func TestConfig_Match(t *testing.T) {
	base, vip := Limit{Requests: 1, Window: time.Second}, Limit{Requests: 9, Window: time.Second}
	cfg := &Config{Routes: []Route{{Path: "/a", Limit: base, APIKeyLimits: map[string]Limit{"vip": vip}}}}

	for _, tt := range []struct {
		path, apiKey, key string
		limit             Limit
	}{
		{"/a/x", "", "/a", base},
		{"/a", "other", "/a:other", base},
		{"/a", "vip", "/a:vip", vip},
		{"/b", "vip", "", Limit{}},
	} {
		if _, key, limit := cfg.Match(tt.path, tt.apiKey); key != tt.key || limit != tt.limit {
			t.Errorf("Match(%q, %q) = %q, %v, want %q, %v", tt.path, tt.apiKey, key, limit, tt.key, tt.limit)
		}
	}
}
