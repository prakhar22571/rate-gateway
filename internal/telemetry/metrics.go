package telemetry

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	RequestsAllowedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_requests_allowed_total",
		Help: "Requests admitted by the rate limiter, by route and client key.",
	}, []string{"route", "client"})

	RequestsDeniedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_requests_denied_total",
		Help: "Requests denied by the rate limiter, by route and client key.",
	}, []string{"route", "client"})

	UpstreamLatencySeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "gateway_upstream_latency_seconds",
		Help:    "Latency of proxied upstream calls.",
		Buckets: prometheus.DefBuckets,
	}, []string{"route", "upstream"})

	// Numeric value matches gobreaker.State: 0 closed, 1 half-open, 2 open.
	CircuitBreakerState = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "gateway_circuit_breaker_state",
		Help: "Circuit breaker state per upstream (0=closed, 1=half-open, 2=open).",
	}, []string{"upstream"})
)

func MetricsHandler() http.Handler {
	return promhttp.Handler()
}
