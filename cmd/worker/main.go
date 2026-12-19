package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/localrtc/yatrika/internal/config"
	"github.com/localrtc/yatrika/internal/eta"
	"github.com/localrtc/yatrika/internal/gtfs"
	"github.com/localrtc/yatrika/internal/kafka"
	"github.com/localrtc/yatrika/internal/observability"
	redisstore "github.com/localrtc/yatrika/internal/redis"
	"github.com/localrtc/yatrika/internal/repository"
	"github.com/localrtc/yatrika/internal/telemetry"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	cfgPath := flag.String("config", os.Getenv("YATRIKA_CONFIG"), "path to YAML config file")
	healthPort := flag.Int("health-port", 8082, "HTTP port for worker /healthz, /readyz, and /metrics")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		os.Exit(1)
	}

	logger := observability.NewLogger(cfg.Log.Level, cfg.Log.Format, "yatrika-worker")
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
		initCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		if err := kafka.EnsureTopics(initCtx, cfg.Kafka, logger); err != nil {
			logger.Warn("kafka topic init warning", "error", err)
		}
		cancel()
	}

	producer := kafka.NewProducer(cfg.Kafka, metrics, logger)
	defer func() { _ = producer.Close() }()

	etaEng := eta.NewEngine(cfg.ETA, cfg.Telemetry.StaleThreshold)
	processor := telemetry.NewProcessor(pool, redisStore, producer, etaEng, cfg, metrics, logger)

	// Start bounded pool of Kafka consumer workers (group coordinates partitions automatically).
	var wg sync.WaitGroup
	consumers := make([]*kafka.Consumer, cfg.Telemetry.WorkerConcurrency)
	for i := 0; i < cfg.Telemetry.WorkerConcurrency; i++ {
		c := kafka.NewConsumer(cfg.Kafka, cfg.Kafka.RawTopic, cfg.Kafka.GroupID, metrics, logger)
		consumers[i] = c
		wg.Add(1)
		go func(idx int, consumer *kafka.Consumer) {
			defer wg.Done()
			logger.Info("telemetry consumer started", "worker_id", idx, "topic", cfg.Kafka.RawTopic, "group", cfg.Kafka.GroupID)
			if err := consumer.Run(ctx, processor.HandleMessage); err != nil {
				logger.Error("consumer stopped with error", "worker_id", idx, "error", err)
			}
		}(i, c)
	}

	// Start optional independent GTFS-RT feed pollers (disabled unless explicitly configured).
	poller := gtfs.NewRTPollerManager(cfg.GTFSRT.Feeds, func(fCtx context.Context, feedName, kind string, body []byte) error {
		logger.Debug("received GTFS-RT payload", "feed", feedName, "kind", kind, "bytes", len(body))
		return nil
	}, logger)
	pollerWG := poller.Start(ctx)

	// Operational probe & metrics server
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "service": "yatrika-worker"})
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		deps := map[string]string{"postgres": "ok", "redis": "ok", "kafka": "ok"}
		code := http.StatusOK
		if err := pool.Ping(r.Context()); err != nil {
			deps["postgres"] = "error"
			code = http.StatusServiceUnavailable
		}
		if err := redisStore.Ping(r.Context()); err != nil {
			deps["redis"] = "error"
			code = http.StatusServiceUnavailable
		}
		if err := producer.Ping(r.Context()); err != nil {
			deps["kafka"] = "error"
			code = http.StatusServiceUnavailable
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(map[string]any{"dependencies": deps})
	})
	mux.Handle("/metrics", promhttp.Handler())

	opsSrv := &http.Server{
		Addr:              fmt.Sprintf(":%d", *healthPort),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		logger.Info("worker metrics/health server listening", "port", *healthPort)
		if err := opsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("worker health server failed", "error", err)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down telemetry worker")
	for _, c := range consumers {
		_ = c.Close()
	}
	wg.Wait()
	pollerWG.Wait()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = opsSrv.Shutdown(shutCtx)
	logger.Info("telemetry worker stopped")
}
