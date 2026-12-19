package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/localrtc/yatrika/internal/config"
	"github.com/localrtc/yatrika/internal/handler"
	"github.com/localrtc/yatrika/internal/kafka"
	"github.com/localrtc/yatrika/internal/observability"
	redisstore "github.com/localrtc/yatrika/internal/redis"
	"github.com/localrtc/yatrika/internal/repository"
	"github.com/localrtc/yatrika/internal/service"
)

func main() {
	cfgPath := flag.String("config", os.Getenv("YATRIKA_CONFIG"), "path to YAML config file")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		os.Exit(1)
	}

	logger := observability.NewLogger(cfg.Log.Level, cfg.Log.Format, "yatrika-api")
	metrics := observability.NewMetrics(nil, "yatrika")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if cfg.Server.PprofEnabled {
		observability.StartPprof(ctx, cfg.Server.PprofAddr, logger)
	}

	pool, err := repository.NewPool(ctx, cfg.Database)
	if err != nil {
		logger.Error("failed to connect to PostgreSQL", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	redisStore := redisstore.NewStore(cfg.Redis, cfg.Telemetry.StaleThreshold, metrics)
	defer func() { _ = redisStore.Close() }()

	if cfg.Kafka.AutoCreateTopics {
		initCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		if err := kafka.EnsureTopics(initCtx, cfg.Kafka, logger); err != nil {
			logger.Warn("kafka topic initialization deferred", "error", err)
		}
		cancel()
	}

	producer := kafka.NewProducer(cfg.Kafka, metrics, logger)
	defer func() { _ = producer.Close() }()

	svc := service.NewTransitService(pool, redisStore, producer, cfg, metrics)
	api := handler.NewAPI(svc, cfg, metrics, logger, func(rCtx context.Context) map[string]string {
		deps := map[string]string{
			"postgres": "ok",
			"redis":    "ok",
			"kafka":    "ok",
		}
		if err := pool.Ping(rCtx); err != nil {
			deps["postgres"] = "error: " + err.Error()
		}
		if err := redisStore.Ping(rCtx); err != nil {
			deps["redis"] = "error: " + err.Error()
		}
		if err := producer.Ping(rCtx); err != nil {
			deps["kafka"] = "error: " + err.Error()
		}
		return deps
	})

	srv := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.Server.APIPort),
		Handler:      api.Router(ctx),
		ReadTimeout:  cfg.Server.ReadTimeout,
		WriteTimeout: cfg.Server.WriteTimeout,
		IdleTimeout:  cfg.Server.IdleTimeout,
	}

	go func() {
		logger.Info("API server listening", "port", cfg.Server.APIPort)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("API server failed", "error", err)
			stop()
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down API server")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("API server forced shutdown", "error", err)
	}
	logger.Info("API server stopped")
}
