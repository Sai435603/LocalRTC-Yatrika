package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/localrtc/yatrika/internal/config"
	"github.com/localrtc/yatrika/internal/observability"
	redisstore "github.com/localrtc/yatrika/internal/redis"
	ws "github.com/localrtc/yatrika/internal/websocket"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	cfgPath := flag.String("config", os.Getenv("YATRIKA_CONFIG"), "path to YAML config file")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		os.Exit(1)
	}

	logger := observability.NewLogger(cfg.Log.Level, cfg.Log.Format, "yatrika-websocket")
	metrics := observability.NewMetrics(nil, "yatrika")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if cfg.Server.PprofEnabled {
		observability.StartPprof(ctx, cfg.Server.PprofAddr, logger)
	}

	redisStore := redisstore.NewStore(cfg.Redis, cfg.Telemetry.StaleThreshold, metrics)
	defer func() { _ = redisStore.Close() }()

	hub := ws.NewHub(cfg.WebSocket, cfg.Server.CORSAllowedOrigins, metrics, logger)
	go hub.RunRedisBridge(ctx, redisStore)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", hub.ServeWS)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":             "ok",
			"active_connections": hub.ActiveConnections(),
		})
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		code := http.StatusOK
		redisStatus := "ok"
		if err := redisStore.Ping(r.Context()); err != nil {
			code = http.StatusServiceUnavailable
			redisStatus = "error"
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"dependencies": map[string]string{"redis": redisStatus},
		})
	})
	mux.Handle("/metrics", promhttp.Handler())

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Server.WSPort),
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		logger.Info("WebSocket gateway listening", "port", cfg.Server.WSPort)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("WebSocket server failed", "error", err)
			stop()
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down WebSocket gateway")
	hub.Shutdown()
	shutCtx, cancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	logger.Info("WebSocket gateway stopped")
}
