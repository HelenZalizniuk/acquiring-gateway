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
	kafkaconsumer "acquiring-gateway/internal/paymentsvc/kafkaconsumer"
	"acquiring-gateway/internal/paymentsvc/repository"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	shutdownTimeout  = 5 * time.Second
	defaultAdminAddr = ":9093"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := observability.InitTracer(ctx, "payment-consumer")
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

	prometheus.MustRegister(observability.NewPGXPoolCollector(pool, "payment-consumer"))

	adminAddr := config.EnvOr("ADMIN_ADDR", defaultAdminAddr)
	adminSrv := observability.NewAdminServer(adminAddr, prometheus.DefaultGatherer, pool, false)
	go func() {
		logger.Info("admin server started (metrics, healthz)", "addr", adminAddr)
		if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("admin server failed", "err", err)
		}
	}()

	store := kafkaconsumer.NewProcessedStore(pool)
	cfg := kafkaconsumer.Config{
		Brokers: config.EnvCSV("KAFKA_BROKERS", config.DefaultKafkaBrokers),
		Topic:   config.EnvOr("KAFKA_TOPIC", config.DefaultKafkaTopic),
		GroupID: config.EnvOr("KAFKA_GROUP_ID", config.DefaultKafkaGroupID),
	}

	handler := func(ctx context.Context, msg kafkaconsumer.Message) error {
		args := append([]any{
			"event_id", msg.EventID,
			"event_type", msg.EventType,
			"aggregate_id", msg.AggregateID,
		}, observability.LogAttrsWithTrace(ctx)...)
		logger.InfoContext(ctx, "handling payment event", args...)

		switch msg.EventType {
		case repository.EventTypeCreated, repository.EventTypeCompleted, repository.EventTypeCompensated:
			return nil
		default:
			logger.WarnContext(ctx, "unknown event type, ack as processed",
				append([]any{"event_type", msg.EventType}, observability.LogAttrsWithTrace(ctx)...)...)
			return nil
		}
	}

	consumer := kafkaconsumer.New(cfg, store, handler, logger)
	defer func() {
		if closeErr := consumer.Close(); closeErr != nil {
			logger.Error("failed to close kafka consumer", "err", closeErr)
		}
	}()

	logger.Info("payment kafka consumer starting", "brokers", cfg.Brokers, "topic", cfg.Topic)
	if err := consumer.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("consumer stopped", "err", err)
		os.Exit(1)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := adminSrv.Shutdown(shutdownCtx); err != nil {
		logger.Error("admin server shutdown failed", "err", err)
	}

	logger.Info("consumer stopped")
}
