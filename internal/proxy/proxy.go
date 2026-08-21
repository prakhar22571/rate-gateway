package proxy

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog/log"
	"github.com/sony/gobreaker"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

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
	failureThreshold uint32
	cooldown         time.Duration

	mu        sync.Mutex
	upstreams map[string]*upstream
}

func New(routes *config.Watcher, lim limiter.Limiter, failureThreshold uint32, cooldown time.Duration) *Proxy {
	return &Proxy{
		routes:           routes,
		limiter:          lim,
		failureThreshold: failureThreshold,
		cooldown:         cooldown,
		upstreams:        make(map[string]*upstream),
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

	u, err := p.upstreamFor(route.Upstream)
	if err != nil {
		outcome, reqErr = "error", err
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	upstreamCtx, upstreamSpan := tracer.Start(ctx, "upstream.call", trace.WithAttributes(attribute.String("upstream", route.Upstream)))
	upstreamStart := time.Now()
	rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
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
	// real response (or ReverseProxy's own 502) to rec; nothing left to do.
	if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
		outcome, reqErr = "error", err
		http.Error(w, "circuit breaker open", http.StatusServiceUnavailable)
		return
	}
	if err != nil {
		outcome, reqErr = "error", err
		return
	}
	outcome = "allowed"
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

// WriteHeader is the only signal ReverseProxy gives us of the upstream's
// status (it's always called, even on a dial failure via the default
// ErrorHandler's 502), so recording it here is how the breaker's closure
// tells success from failure.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}
