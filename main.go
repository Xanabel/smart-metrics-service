package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"smart-metrics-service/analytics"
	"smart-metrics-service/cache"
	"smart-metrics-service/handlers"
)

func getEnv(key, fallback string) string {
	value := os.Getenv(key)

	if value == "" {
		return fallback
	}

	return value
}

func getEnvInt(key string, fallback int) int {
	value, err := strconv.Atoi(os.Getenv(key))

	if err != nil || value <= 0 {
		return fallback
	}

	return value
}

func getEnvFloat(key string, fallback float64) float64 {
	value, err := strconv.ParseFloat(os.Getenv(key), 64)

	if err != nil || value <= 0 {
		return fallback
	}

	return value
}

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)

	port := getEnv("PORT", "8080")
	redisAddress := getEnv("REDIS_ADDR", "redis:6379")
	redisPassword := os.Getenv("REDIS_PASSWORD")

	windowSize := getEnvInt("WINDOW_SIZE", 50)
	threshold := getEnvFloat("ANOMALY_THRESHOLD", 2.0)
	cacheTTL := getEnvInt("CACHE_TTL_SECONDS", 300)

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	engineCtx, cancelEngine := context.WithCancel(
		context.Background(),
	)
	defer cancelEngine()

	engine := analytics.NewEngine(
		windowSize,
		threshold,
	)

	redisCache := cache.NewRedisCache(
		redisAddress,
		redisPassword,
		time.Duration(cacheTTL)*time.Second,
	)
	defer redisCache.Close()
	engine.SetHistoryStore(redisCache)
	engine.Start(engineCtx)

	pingCtx, cancelPing := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)

	err := redisCache.Ping(pingCtx)
	cancelPing()

	if err != nil {
		log.Printf("[WARN] Redis unavailable: %v", err)
	} else {
		log.Println("[INFO] Redis connected")
	}

	handler := handlers.NewHandler(engine, redisCache)

	mux := http.NewServeMux()

	mux.Handle(
		"/ingest",
		handlers.MetricsMiddleware(
			"/ingest",
			http.HandlerFunc(handler.Ingest),
		),
	)

	mux.Handle(
		"/analyze",
		handlers.MetricsMiddleware(
			"/analyze",
			http.HandlerFunc(handler.Analyze),
		),
	)

	mux.HandleFunc("/health", handler.Health)
	mux.HandleFunc("/ready", handler.Ready)

	mux.Handle("/metrics", promhttp.Handler())

	if getEnv("ENABLE_PPROF", "false") == "true" {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

		log.Println("[INFO] pprof enabled")
	}

	server := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadTimeout:       5 * time.Second,
		ReadHeaderTimeout: 3 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	serverErrors := make(chan error, 1)

	go func() {
		log.Println("[INFO] Smart Metrics Service started")
		log.Printf("[INFO] HTTP port: %s", port)
		log.Printf("[INFO] Redis address: %s", redisAddress)
		log.Printf("[INFO] Analytics window: %d", windowSize)
		log.Printf("[INFO] Anomaly threshold: %.2f", threshold)
		log.Printf("[INFO] Cache TTL: %d seconds", cacheTTL)
		log.Println("[INFO] Prometheus metrics: /metrics")

		serverErrors <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Printf("[ERROR] HTTP server: %v", err)
		}

	case <-ctx.Done():
		log.Println("[INFO] Shutdown signal received")

		shutdownCtx, cancelShutdown := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)
		defer cancelShutdown()

		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("[ERROR] Shutdown failed: %v", err)
			_ = server.Close()
		} else {
			log.Println("[INFO] Server stopped successfully")
		}
	}
}
