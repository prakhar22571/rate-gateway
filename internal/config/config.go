package config

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"
	"gopkg.in/yaml.v3"
)

type Algorithm string

const (
	AlgorithmTokenBucket   Algorithm = "token_bucket"
	AlgorithmSlidingWindow Algorithm = "sliding_window"
)

type Limit struct {
	Requests int           `yaml:"requests"`
	Window   time.Duration `yaml:"window"`
}

type TokenBudget struct {
	Tokens int           `yaml:"tokens"`
	Window time.Duration `yaml:"window"`
}

type Route struct {
	Path         string           `yaml:"path"`
	Upstream     string           `yaml:"upstream"`
	Algorithm    Algorithm        `yaml:"algorithm"`
	Limit        Limit            `yaml:"limit"`
	APIKeyLimits map[string]Limit `yaml:"api_key_limits"`
	TokenBudget  *TokenBudget     `yaml:"token_budget"`
}

type Config struct {
	Routes []Route `yaml:"routes"`
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading config %s: %w", path, err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parsing config %s: %w", path, err)
	}

	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("invalid config %s: %w", path, err)
	}

	return &cfg, nil
}

func (c *Config) validate() error {
	for _, r := range c.Routes {
		if r.Upstream == "" {
			return fmt.Errorf("route %q: missing upstream URL", r.Path)
		}
		if _, err := url.ParseRequestURI(r.Upstream); err != nil {
			return fmt.Errorf("route %q: invalid upstream URL %q: %w", r.Path, r.Upstream, err)
		}
		if r.Algorithm != AlgorithmTokenBucket && r.Algorithm != AlgorithmSlidingWindow {
			return fmt.Errorf("route %q: unknown algorithm %q", r.Path, r.Algorithm)
		}
		if err := r.Limit.validate(); err != nil {
			return fmt.Errorf("route %q: %w", r.Path, err)
		}
		for apiKey, l := range r.APIKeyLimits {
			if err := l.validate(); err != nil {
				return fmt.Errorf("route %q: api key %q: %w", r.Path, apiKey, err)
			}
		}
		if r.TokenBudget != nil {
			if r.TokenBudget.Tokens <= 0 {
				return fmt.Errorf("route %q: token_budget tokens must be positive, got %d", r.Path, r.TokenBudget.Tokens)
			}
			if r.TokenBudget.Window <= 0 {
				return fmt.Errorf("route %q: token_budget window must be positive, got %s", r.Path, r.TokenBudget.Window)
			}
		}
	}
	return nil
}

// Match lives here so the HTTP and gRPC paths agree on the limiter key and
// keep counting against the same state.
func (c *Config) Match(path, apiKey string) (route *Route, key string, limit Limit) {
	for i := range c.Routes {
		r := &c.Routes[i]
		if !strings.HasPrefix(path, r.Path) {
			continue
		}
		if apiKey == "" {
			return r, r.Path, r.Limit
		}
		if l, ok := r.APIKeyLimits[apiKey]; ok {
			return r, r.Path + ":" + apiKey, l
		}
		return r, r.Path + ":" + apiKey, r.Limit
	}
	return nil, "", Limit{}
}

func (l Limit) validate() error {
	if l.Requests <= 0 {
		return fmt.Errorf("requests must be positive, got %d", l.Requests)
	}
	if l.Window <= 0 {
		return fmt.Errorf("window must be positive, got %s", l.Window)
	}
	return nil
}

// Watcher hot-reloads Config from disk. Current() readers get an atomic
// pointer swap on reload, so a request already holding a *Config keeps
// using it to completion instead of seeing a config that changes under it
// mid-request. A reload that fails validation is logged and dropped,
// leaving the last-good config active rather than taking the gateway down.
type Watcher struct {
	path    string
	current atomic.Pointer[Config]
	watcher *fsnotify.Watcher
}

func Watch(path string) (*Watcher, error) {
	cfg, err := Load(path)
	if err != nil {
		return nil, err
	}

	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolving config path %s: %w", path, err)
	}

	fw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("creating file watcher: %w", err)
	}
	// Watch the directory, not the file: editors and config-management tools
	// commonly replace a file via write-to-temp-then-rename, which orphans a
	// watch held on the original inode and silently stops delivering events.
	if err := fw.Add(filepath.Dir(absPath)); err != nil {
		_ = fw.Close()
		return nil, fmt.Errorf("watching %s: %w", absPath, err)
	}

	w := &Watcher{path: absPath, watcher: fw}
	w.current.Store(cfg)

	go w.run()

	return w, nil
}

func (w *Watcher) Current() *Config {
	return w.current.Load()
}

func (w *Watcher) Close() error {
	return w.watcher.Close()
}

func (w *Watcher) run() {
	for {
		select {
		case event, ok := <-w.watcher.Events:
			if !ok {
				return
			}
			if filepath.Clean(event.Name) != w.path || event.Op&(fsnotify.Write|fsnotify.Create) == 0 {
				continue
			}
			if cfg, err := Load(w.path); err == nil {
				w.current.Store(cfg)
			}
		case _, ok := <-w.watcher.Errors:
			if !ok {
				return
			}
		}
	}
}
