// Package metrics defines the gateway's Prometheus metrics.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Metrics holds every collector, registered on its own registry.
type Metrics struct {
	Registry *prometheus.Registry

	Requests        *prometheus.CounterVec   // route, code
	RequestDuration *prometheus.HistogramVec // route
	Decisions       *prometheus.CounterVec   // rule, decision
	LimiterDuration *prometheus.HistogramVec // algorithm
	BreakerState    prometheus.Gauge         // 0 closed, 1 open, 2 half-open
	Fallbacks       *prometheus.CounterVec   // reason
	Reloads         *prometheus.CounterVec   // result
}

// New creates and registers all metrics.
func New() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		Registry: reg,
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_requests_total",
			Help: "Requests handled by the gateway, by route and status code.",
		}, []string{"route", "code"}),
		RequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gateway_request_duration_seconds",
			Help:    "End-to-end request latency through the gateway.",
			Buckets: []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
		}, []string{"route"}),
		Decisions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_ratelimit_decisions_total",
			Help: "Rate limit decisions, by rule and decision (allowed/rejected).",
		}, []string{"rule", "decision"}),
		LimiterDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gateway_ratelimit_check_duration_seconds",
			Help:    "Time spent making one rate limit decision (includes the Redis round trip).",
			Buckets: []float64{.0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5},
		}, []string{"algorithm"}),
		BreakerState: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gateway_redis_breaker_state",
			Help: "Redis circuit breaker: 0 closed (healthy), 1 open (degraded), 2 half-open.",
		}),
		Fallbacks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_ratelimit_fallbacks_total",
			Help: "Decisions made without Redis (failure_mode applied), by reason: error or breaker_open.",
		}, []string{"reason"}),
		Reloads: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_config_reloads_total",
			Help: "Config hot reloads, by result.",
		}, []string{"result"}),
	}
	reg.MustRegister(
		m.Requests, m.RequestDuration, m.Decisions, m.LimiterDuration, m.BreakerState, m.Fallbacks, m.Reloads,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}
