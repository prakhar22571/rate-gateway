package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog/log"
	"github.com/sony/gobreaker"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"rate-gateway/internal/budget"
	"rate-gateway/internal/config"
	"rate-gateway/internal/limiter"
	"rate-gateway/internal/telemetry"
)

var tracer = otel.Tracer("rate-gateway/proxy")

type upstream struct {
	proxy   *httputil.ReverseProxy
	breaker *gobreaker.CircuitBreaker
}

type Proxy struct {
	routes           *config.Watcher
	limiter          limiter.Limiter
	redisClient      *redis.Client
	failureThreshold uint32
	cooldown         time.Duration

	mu        sync.Mutex
	upstreams map[string]*upstream
	budgets   map[string]*budget.Budget
}

func New(routes *config.Watcher, lim limiter.Limiter, redisClient *redis.Client, failureThreshold uint32, cooldown time.Duration) *Proxy {
	return &Proxy{
		routes:           routes,
		limiter:          lim,
		redisClient:      redisClient,
		failureThreshold: failureThreshold,
		cooldown:         cooldown,
		upstreams:        make(map[string]*upstream),
		budgets:          make(map[string]*budget.Budget),
	}
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx, span := tracer.Start(r.Context(), "gateway.request",
		trace.WithAttributes(attribute.String("http.method", r.Method), attribute.String("http.path", r.URL.Path)))
	defer span.End()

	routePath, clientKey, outcome := "unmatched", "anonymous", ""
	var reqErr error
	defer func() {
		if reqErr != nil {
			span.RecordError(reqErr)
			span.SetStatus(otelcodes.Error, reqErr.Error())
		}
		event := log.Info()
		if reqErr != nil {
			event = log.Error().Err(reqErr)
		}
		event.Str("route", routePath).Str("client_key", clientKey).Str("outcome", outcome).
			Dur("latency", time.Since(start)).Msg("request handled")
	}()

	cfg := p.routes.Current()

	var route *config.Route
	for i := range cfg.Routes {
		if strings.HasPrefix(r.URL.Path, cfg.Routes[i].Path) {
			route = &cfg.Routes[i]
			break
		}
	}
	if route == nil {
		outcome, reqErr = "error", fmt.Errorf("no route configured for %s", r.URL.Path)
		http.NotFound(w, r)
		return
	}
	routePath = route.Path

	limit := limiter.Limit{Requests: route.Limit.Requests, Window: route.Limit.Window}
	key := route.Path
	if apiKey := r.Header.Get("X-API-Key"); apiKey != "" {
		clientKey = apiKey
		key = route.Path + ":" + apiKey
		if l, ok := route.APIKeyLimits[apiKey]; ok {
			limit = limiter.Limit{Requests: l.Requests, Window: l.Window}
		}
	}

	limiterCtx, limiterSpan := tracer.Start(ctx, "limiter.check")
	allowed, err := p.limiter.Allow(limiterCtx, key, limit)
	limiterSpan.End()
	if err != nil {
		outcome, reqErr = "error", err
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !allowed {
		outcome = "denied"
		telemetry.RequestsDeniedTotal.WithLabelValues(routePath, clientKey).Inc()
		w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(limit.Window.Seconds()))))
		http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
		return
	}
	telemetry.RequestsAllowedTotal.WithLabelValues(routePath, clientKey).Inc()

	var bud *budget.Budget
	if route.TokenBudget != nil {
		bud, err = p.budgetFor(ctx, route)
		if err != nil {
			outcome, reqErr = "error", err
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		remaining, err := bud.Remaining(ctx, "budget:"+key)
		if err != nil {
			outcome, reqErr = "error", err
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if remaining <= 0 {
			outcome = "denied"
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_ = json.NewEncoder(w).Encode(budgetExhaustedResponse{
				Error:      "budget exhausted",
				RetryAfter: route.TokenBudget.Window.String(),
			})
			return
		}
	}

	u, err := p.upstreamFor(route.Upstream)
	if err != nil {
		outcome, reqErr = "error", err
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	upstreamCtx, upstreamSpan := tracer.Start(ctx, "upstream.call", trace.WithAttributes(attribute.String("upstream", route.Upstream)))
	upstreamStart := time.Now()
	rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
	if bud != nil {
		rec.body = &bytes.Buffer{}
	}
	_, err = u.breaker.Execute(func() (interface{}, error) {
		u.proxy.ServeHTTP(rec, r.WithContext(upstreamCtx))
		if rec.status >= 500 {
			return nil, fmt.Errorf("upstream returned status %d", rec.status)
		}
		return nil, nil
	})
	telemetry.UpstreamLatencySeconds.WithLabelValues(routePath, route.Upstream).Observe(time.Since(upstreamStart).Seconds())
	upstreamSpan.End()

	// Any other error means the closure ran and already wrote the upstream's
	// real response (or ReverseProxy's own 502) to rec; nothing left to do,
	// unless rec buffered it (budget routes) – then flush it so the client
	// gets the real 5xx instead of a dropped connection.
	if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
		outcome, reqErr = "error", err
		http.Error(w, "circuit breaker open", http.StatusServiceUnavailable)
		return
	}
	if err != nil {
		outcome, reqErr = "error", err
		// A buffered (non-streaming) error response still needs flushing; a
		// streaming one has already reached the client mid-flight.
		if rec.body != nil && !rec.streaming {
			rec.ResponseWriter.WriteHeader(rec.status)
			_, _ = rec.ResponseWriter.Write(rec.body.Bytes())
		}
		return
	}
	outcome = "allowed"

	if bud != nil {
		used, ok := tokensUsed(rec.body.Bytes())
		if !ok {
			outcome, reqErr = "error", fmt.Errorf("no tokens_used in upstream response")
		}
		remaining, spendErr := bud.Spend(ctx, "budget:"+key, used)
		if spendErr != nil && !errors.Is(spendErr, budget.ErrExceeded) {
			outcome, reqErr = "error", spendErr
		}

		if rec.streaming {
			// The stream already went out; the budget can only follow as a
			// final event on the same stream.
			_, _ = fmt.Fprintf(rec.ResponseWriter, "data: {\"budget_remaining\":%d,\"budget_limit\":%d}\n\n",
				remaining, route.TokenBudget.Tokens)
			if fl, ok := rec.ResponseWriter.(http.Flusher); ok {
				fl.Flush()
			}
		} else {
			// rec held the whole body so these headers can precede it.
			w.Header().Set("X-Budget-Remaining", strconv.Itoa(remaining))
			w.Header().Set("X-Budget-Limit", strconv.Itoa(route.TokenBudget.Tokens))
			rec.ResponseWriter.WriteHeader(rec.status)
			_, _ = rec.ResponseWriter.Write(rec.body.Bytes())
		}
	}
}

func (p *Proxy) upstreamFor(target string) (*upstream, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if u, ok := p.upstreams[target]; ok {
		return u, nil
	}

	targetURL, err := url.Parse(target)
	if err != nil {
		return nil, fmt.Errorf("parsing upstream %q: %w", target, err)
	}

	u := &upstream{
		proxy: httputil.NewSingleHostReverseProxy(targetURL),
		breaker: gobreaker.NewCircuitBreaker(gobreaker.Settings{
			Name: target,
			ReadyToTrip: func(counts gobreaker.Counts) bool {
				return counts.ConsecutiveFailures >= p.failureThreshold
			},
			Timeout: p.cooldown,
			OnStateChange: func(name string, from, to gobreaker.State) {
				log.Warn().Str("upstream", name).Str("from", from.String()).Str("to", to.String()).Msg("circuit breaker state change")
				telemetry.CircuitBreakerState.WithLabelValues(name).Set(float64(to))
			},
		}),
	}
	telemetry.CircuitBreakerState.WithLabelValues(target).Set(float64(gobreaker.StateClosed))
	p.upstreams[target] = u
	return u, nil
}

func (p *Proxy) budgetFor(ctx context.Context, route *config.Route) (*budget.Budget, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if b, ok := p.budgets[route.Path]; ok {
		return b, nil
	}

	b, err := budget.New(ctx, p.redisClient, route.TokenBudget.Tokens, route.TokenBudget.Window)
	if err != nil {
		return nil, fmt.Errorf("initializing token budget for %q: %w", route.Path, err)
	}
	p.budgets[route.Path] = b
	return b, nil
}

type budgetExhaustedResponse struct {
	Error      string `json:"error"`
	RetryAfter string `json:"retry_after"`
}

// WriteHeader is the only signal ReverseProxy gives us of the upstream's
// status (it's always called, even on a dial failure via the default
// ErrorHandler's 502), so recording it here is how the breaker's closure
// tells success from failure.
//
// body is only set for token-budget routes. A non-streaming upstream response
// is held there in full so X-Budget-Remaining can be set before any byte
// reaches the client. A streaming (text/event-stream) response can't be held
// – it's flushed through chunk by chunk and also teed into body, so ServeHTTP
// can read tokens_used out of the completed stream afterwards and append its
// own terminal budget event.
type statusRecorder struct {
	http.ResponseWriter
	status    int
	body      *bytes.Buffer
	streaming bool
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	if r.body == nil {
		r.ResponseWriter.WriteHeader(status)
		return
	}
	r.streaming = strings.HasPrefix(r.Header().Get("Content-Type"), "text/event-stream")
	if r.streaming {
		r.ResponseWriter.WriteHeader(status)
	}
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if r.body == nil {
		return r.ResponseWriter.Write(b)
	}
	r.body.Write(b)
	if r.streaming {
		n, err := r.ResponseWriter.Write(b)
		if fl, ok := r.ResponseWriter.(http.Flusher); ok {
			fl.Flush()
		}
		return n, err
	}
	return len(b), nil
}

var tokensUsedRe = regexp.MustCompile(`"tokens_used"\s*:\s*(\d+)`)

// tokensUsed pulls the count out of either the JSON response body
// ({"reply":..,"tokens_used":N}) or the stream's terminal SSE event
// (data: {"done":true,"tokens_used":N}).
func tokensUsed(body []byte) (int, bool) {
	m := tokensUsedRe.FindSubmatch(body)
	if m == nil {
		return 0, false
	}
	n, err := strconv.Atoi(string(m[1]))
	return n, err == nil
}
