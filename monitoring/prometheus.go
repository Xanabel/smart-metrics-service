package monitoring

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	HTTPRequests = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total number of HTTP requests",
		},
		[]string{"method", "endpoint", "status"},
	)

	HTTPDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name: "http_request_duration_seconds",
			Help: "HTTP request duration in seconds",
			Buckets: []float64{
				0.001, 0.0025, 0.005, 0.01,
				0.025, 0.05, 0.1, 0.25,
				0.5, 1, 2.5, 5,
			},
		},
		[]string{"method", "endpoint"},
	)

	ProcessedMetrics = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "processed_metrics_total",
			Help: "Total number of processed metrics",
		},
	)

	AnalyzedMetrics = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "analyzed_metrics_total",
			Help: "Metrics evaluated against a full window",
		},
	)

	Anomalies = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "anomalies_total",
			Help: "Total number of detected anomalies",
		},
		[]string{"type"},
	)

	AnomalousEvents = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "anomalous_events_total",
			Help: "Events containing at least one anomaly",
		},
	)

	PredictedCPU = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "predicted_cpu_percent",
			Help: "Predicted CPU utilization",
		},
	)

	PredictedRPS = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "predicted_rps",
			Help: "Predicted requests per second",
		},
	)

	CacheHits = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "cache_hits_total",
			Help: "Total number of Redis cache hits",
		},
	)

	CacheMisses = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "cache_misses_total",
			Help: "Total number of Redis cache misses",
		},
	)

	CacheErrors = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "cache_errors_total",
			Help: "Total number of Redis errors",
		},
	)

	AnalysisDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name: "analysis_duration_seconds",
			Help: "Duration of metric analysis",
			Buckets: []float64{
				0.0001, 0.0005, 0.001,
				0.005, 0.01, 0.025,
				0.05, 0.1, 0.5, 1,
			},
		},
	)

	AnalyticsWindowSize = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "analytics_window_size",
			Help: "Current number of events in the window",
		},
	)
)

func RecordRequest(
	method string,
	endpoint string,
	status string,
	duration time.Duration,
) {
	HTTPRequests.WithLabelValues(
		method,
		endpoint,
		status,
	).Inc()

	HTTPDuration.WithLabelValues(
		method,
		endpoint,
	).Observe(duration.Seconds())
}

func RecordAnalysis(
	cpu float64,
	rps float64,
	cpuAnomaly bool,
	rpsAnomaly bool,
	windowSize int,
	windowReady bool,
	duration time.Duration,
) {
	ProcessedMetrics.Inc()

	PredictedCPU.Set(cpu)
	PredictedRPS.Set(rps)

	AnalyticsWindowSize.Set(float64(windowSize))

	AnalysisDuration.Observe(duration.Seconds())

	if !windowReady {
		return
	}

	AnalyzedMetrics.Inc()

	if cpuAnomaly {
		Anomalies.WithLabelValues("cpu").Inc()
	}

	if rpsAnomaly {
		Anomalies.WithLabelValues("rps").Inc()
	}

	if cpuAnomaly || rpsAnomaly {
		AnomalousEvents.Inc()
	}
}
