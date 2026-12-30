package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"acquiring-gateway/internal/config"
	"acquiring-gateway/internal/db"
	"acquiring-gateway/internal/observability"
	"acquiring-gateway/internal/paymentsvc/outbox"

	"github.com/prometheus/client_golang/prometheus"
)

const shutdownTimeout = 5 * time.Second

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := observability.InitTracer(ctx, "outbox-worker")
	if err != nil {
		logger.Error("init tracer", "err", err)
		os.Exit(1)
	}
	defer func() {
		if shutErr := shutdownTracer(context.Background()); shutErr != nil {
			logger.Error("failed to shutdown tracer", "err", shutErr)
		}
	}()

	dbURL, err := config.RequireEnv("DATABASE_URL")
	if err != nil {
		logger.Error("load database config", "err", err)
		os.Exit(1)
	}

	pool, err := db.NewPool(ctx, dbURL)
	if err != nil {
		logger.Error("connect to database", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	prometheus.MustRegister(observability.NewPGXPoolCollector(pool, "outbox-worker"))

	brokers := config.EnvCSV("KAFKA_BROKERS", config.DefaultKafkaBrokers)
	topic := config.EnvOr("KAFKA_TOPIC", config.DefaultKafkaTopic)

	pub := outbox.NewPublisher(outbox.PublisherConfig{
		Brokers: brokers,
		Topic:   topic,
	}, logger)

	defer func() {
		if closeErr := pub.Close(); closeErr != nil {
			logger.Error("failed to close outbox-publisher", "err", closeErr)
		}
	}()

	pprofAddr := config.EnvOr("PPROF_ADDR", config.DefaultPprofAddr)
	adminSrv := observability.NewAdminServer(pprofAddr, prometheus.DefaultGatherer, pool, true)
	go func() {
		logger.Info("admin server started (pprof, metrics, healthz)", "addr", pprofAddr)
		if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("admin server", "err", err)
		}
	}()

	defaults := outbox.DefaultConfig()
	workerCfg := outbox.Config{
		WorkersCount:   config.EnvInt("OUTBOX_WORKERS", defaults.WorkersCount),
		BatchSize:      config.EnvInt("OUTBOX_BATCH_SIZE", defaults.BatchSize),
		PollInterval:   config.EnvDuration("OUTBOX_POLL_INTERVAL", defaults.PollInterval),
		StaleOlderThan: config.EnvDuration("OUTBOX_STALE_AFTER", defaults.StaleOlderThan),
	}

	repo := outbox.NewRepository(pool)
	worker := outbox.NewWorker(repo, pub, workerCfg, logger)

	logger.Info("outbox worker process starting", "brokers", brokers, "topic", topic)
	if err := worker.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("outbox worker stopped", "err", err)
		os.Exit(1)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := adminSrv.Shutdown(shutdownCtx); err != nil {
		logger.Error("admin server shutdown failed", "err", err)
	}

	logger.Info("outbox worker stopped")
}
