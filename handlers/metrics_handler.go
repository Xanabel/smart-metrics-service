package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"smart-metrics-service/analytics"
	"smart-metrics-service/cache"
	"smart-metrics-service/models"
	"smart-metrics-service/monitoring"
)

type Handler struct {
	engine *analytics.Engine
	cache  *cache.RedisCache
}

func NewHandler(
	engine *analytics.Engine,
	redisCache *cache.RedisCache,
) *Handler {
	return &Handler{
		engine: engine,
		cache:  redisCache,
	}
}

func writeJSON(
	w http.ResponseWriter,
	status int,
	data any,
) {
	w.Header().Set(
		"Content-Type",
		"application/json",
	)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func writeError(
	w http.ResponseWriter,
	status int,
	message string,
) {
	writeJSON(w, status, map[string]string{
		"error": message,
	})
}

func (h *Handler) Ingest(
	w http.ResponseWriter,
	r *http.Request,
) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed,
			"method not allowed")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

	var metric models.Metric

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&metric); err != nil {
		writeError(w, http.StatusBadRequest,
			"invalid JSON")
		return
	}

	if err := decoder.Decode(new(any)); err != io.EOF {
		writeError(w, http.StatusBadRequest,
			"unexpected additional JSON data")
		return
	}

	if err := metric.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(
		r.Context(),
		3*time.Second,
	)
	defer cancel()

	start := time.Now()

	result, snapshot, err :=
		h.engine.AnalyzeWithSnapshot(ctx, metric)

	if err != nil {
		writeError(w, http.StatusServiceUnavailable,
			"analysis unavailable")
		return
	}

	monitoring.RecordAnalysis(
		result.PredictedCPU,
		result.PredictedRPS,
		result.CPUAnomaly,
		result.RPSAnomaly,
		result.WindowSize,
		result.WindowReady,
		time.Since(start),
	)

	if err := h.cache.SetLatestWithSnapshot(
		ctx, result, snapshot,
	); err != nil {
		monitoring.CacheErrors.Inc()

		writeError(w, http.StatusServiceUnavailable,
			"unable to store analysis result")
		return
	}

	writeJSON(w, http.StatusOK, result)
}

func (h *Handler) Analyze(
	w http.ResponseWriter,
	r *http.Request,
) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed,
			"method not allowed")
		return
	}

	ctx, cancel := context.WithTimeout(
		r.Context(),
		2*time.Second,
	)
	defer cancel()

	mode := r.URL.Query().Get("cache")

	switch mode {
	case "off":
		h.analyzeWithoutCache(ctx, w)
		return

	case "", "on":
		// Normal cached response.

	default:
		writeError(w, http.StatusBadRequest,
			"invalid cache mode")
		return
	}

	result, err := h.cache.GetLatest(ctx)

	if errors.Is(err, cache.ErrCacheMiss) {
		monitoring.CacheMisses.Inc()

		writeError(w, http.StatusNotFound,
			"no analysis available")
		return
	}

	if err != nil {
		monitoring.CacheErrors.Inc()

		writeError(w, http.StatusServiceUnavailable,
			"cache unavailable")
		return
	}

	monitoring.CacheHits.Inc()

	w.Header().Set("X-Cache", "HIT")

	writeJSON(w, http.StatusOK, result)
}

func (h *Handler) analyzeWithoutCache(
	ctx context.Context,
	w http.ResponseWriter,
) {
	snapshot, err := h.cache.GetLatestSnapshot(ctx)

	if errors.Is(err, cache.ErrSnapshotMiss) {
		writeError(w, http.StatusNotFound,
			"no analysis snapshot available")
		return
	}

	if err != nil {
		monitoring.CacheErrors.Inc()

		writeError(w, http.StatusServiceUnavailable,
			"snapshot unavailable")
		return
	}

	result, err := analytics.Recompute(
		ctx,
		snapshot.Metric,
		snapshot.History,
		snapshot.Sequence,
		snapshot.WindowSize,
		snapshot.Threshold,
	)

	if err != nil {
		writeError(w, http.StatusServiceUnavailable,
			"analysis recomputation failed")
		return
	}

	w.Header().Set("X-Cache", "BYPASS")

	writeJSON(w, http.StatusOK, result)
}

func (h *Handler) Health(
	w http.ResponseWriter,
	r *http.Request,
) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status": "ok",
	})
}

func (h *Handler) Ready(
	w http.ResponseWriter,
	r *http.Request,
) {
	ctx, cancel := context.WithTimeout(
		r.Context(),
		time.Second,
	)
	defer cancel()

	if err := h.cache.Ping(ctx); err != nil {
		writeJSON(
			w,
			http.StatusServiceUnavailable,
			map[string]string{
				"status": "not ready",
				"redis":  "unavailable",
			},
		)
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{
		"status": "ready",
		"redis":  "connected",
	})
}

type statusWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (w *statusWriter) WriteHeader(status int) {
	if w.wroteHeader {
		return
	}

	w.status = status
	w.wroteHeader = true
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusWriter) Write(data []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}

	return w.ResponseWriter.Write(data)
}

func MetricsMiddleware(
	endpoint string,
	next http.Handler,
) http.Handler {
	return http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()

			writer := &statusWriter{
				ResponseWriter: w,
				status:         http.StatusOK,
			}

			next.ServeHTTP(writer, r)

			metricEndpoint := endpoint

			if endpoint == "/analyze" &&
				r.URL.Query().Get("cache") == "off" {
				metricEndpoint = "/analyze_uncached"
			}

			monitoring.RecordRequest(
				r.Method,
				metricEndpoint,
				strconv.Itoa(writer.status),
				time.Since(start),
			)
		},
	)
}
