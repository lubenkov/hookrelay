package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	Registry        *prometheus.Registry
	deliveries      *prometheus.CounterVec
	attempts        *prometheus.CounterVec
	attemptDuration *prometheus.HistogramVec
	queueDepth      *prometheus.GaugeVec
	ssrfBlocked     *prometheus.CounterVec
	deferred        *prometheus.CounterVec
}

func New() *Metrics {
	registry := prometheus.NewRegistry()
	m := &Metrics{
		Registry: registry,
		deliveries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hookrelay_deliveries_total",
			Help: "Terminal delivery outcomes by status.",
		}, []string{"status"}),
		attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hookrelay_delivery_attempts_total",
			Help: "Delivery attempts by result.",
		}, []string{"result"}),
		attemptDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "hookrelay_delivery_attempt_duration_seconds",
			Help:    "Duration of receiver HTTP attempts.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}, []string{"result"}),
		queueDepth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "hookrelay_queue_depth",
			Help: "Deliveries currently stored by status.",
		}, []string{"status"}),
		ssrfBlocked: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hookrelay_ssrf_blocked_total",
			Help: "Blocked outbound connections by reason.",
		}, []string{"reason"}),
		deferred: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hookrelay_delivery_deferred_total",
			Help: "Deliveries deferred without an HTTP attempt by reason.",
		}, []string{"reason"}),
	}
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.deliveries,
		m.attempts,
		m.attemptDuration,
		m.queueDepth,
		m.ssrfBlocked,
		m.deferred,
	)
	return m
}

func (m *Metrics) Delivery(status string) {
	m.deliveries.WithLabelValues(status).Inc()
}

func (m *Metrics) Attempt(result string, duration time.Duration) {
	m.attempts.WithLabelValues(result).Inc()
	m.attemptDuration.WithLabelValues(result).Observe(duration.Seconds())
}

func (m *Metrics) Deferred(reason string) {
	m.deferred.WithLabelValues(reason).Inc()
}

func (m *Metrics) SSRFBlocked(reason string) {
	m.ssrfBlocked.WithLabelValues(reason).Inc()
}

func (m *Metrics) SetQueueDepth(depth map[string]int64) {
	for _, status := range []string{"pending", "processing", "succeeded", "dead"} {
		m.queueDepth.WithLabelValues(status).Set(float64(depth[status]))
	}
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}
