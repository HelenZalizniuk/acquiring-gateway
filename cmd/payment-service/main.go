package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	paymentv1 "acquiring-gateway/gen/go/payment/v1"
	"acquiring-gateway/internal/config"
	"acquiring-gateway/internal/db"
	"acquiring-gateway/internal/observability"
	"acquiring-gateway/internal/paymentsvc/repository"
	"acquiring-gateway/internal/paymentsvc/service"
	paymenttemporal "acquiring-gateway/internal/paymentsvc/temporal"
	grpcserver "acquiring-gateway/internal/paymentsvc/transport/grpc"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

const (
	shutdownTimeout  = 10 * time.Second
	defaultAdminAddr = ":9092"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := observability.InitTracer(ctx, "payment-service")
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
	logger.Info("connected to PostgreSQL")

	prometheus.MustRegister(observability.NewPGXPoolCollector(pool, "payment-service"))

	adminAddr := config.EnvOr("ADMIN_ADDR", defaultAdminAddr)
	adminSrv := observability.NewAdminServer(adminAddr, prometheus.DefaultGatherer, pool, false)
	go func() {
		logger.Info("admin server started (metrics, healthz)", "addr", adminAddr)
		if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("admin server failed", "err", err)
		}
	}()

	repo := repository.NewPaymentRepository(pool)
	svc := service.NewPaymentService(repo)

	temporalCfg := paymenttemporal.WorkerConfig{
		HostPort:  config.EnvOr("TEMPORAL_HOST_PORT", config.DefaultTemporalHostPort),
		Namespace: config.EnvOr("TEMPORAL_NAMESPACE", config.DefaultTemporalNS),
		Queue:     config.EnvOr("TEMPORAL_QUEUE", paymenttemporal.PaymentQueue),
	}

	temporalClient, err := paymenttemporal.NewClient(temporalCfg, logger)
	if err != nil {
		logger.Error("connect to temporal", "err", err, "host_port", temporalCfg.HostPort)
		os.Exit(1)
	}
	defer temporalClient.Close()
	logger.Info("connected to Temporal", "host_port", temporalCfg.HostPort)

	go func() {
		if err := paymenttemporal.RunWorker(ctx, temporalCfg, svc, logger); err != nil {
			logger.Error("temporal worker stopped", "err", err)
			stop()
		}
	}()

	paymentServer := grpcserver.NewPaymentServer(svc, logger).WithTemporal(temporalClient, temporalCfg.Queue)

	grpcServer := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
	)
	paymentv1.RegisterPaymentServiceServer(grpcServer, paymentServer)
	reflection.Register(grpcServer)

	addr := config.EnvOr("PAYMENT_GRPC_ADDR", config.DefaultPaymentGRPCAddr)

	var lc net.ListenConfig
	lis, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		logger.Error("listen", "addr", addr, "err", err)
		os.Exit(1)
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("payment gRPC server started", "addr", addr)
		errCh <- grpcServer.Serve(lis)
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			logger.Error("gRPC server failed", "err", err)
			os.Exit(1)
		}
	}

	stopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(stopped)
	}()

	select {
	case <-stopped:
		logger.Info("payment gRPC server stopped gracefully")
	case <-time.After(shutdownTimeout):
		logger.Warn("graceful shutdown timed out, forcing stop")
		grpcServer.Stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := adminSrv.Shutdown(shutdownCtx); err != nil {
		logger.Error("admin server shutdown failed", "err", err)
	}
}
