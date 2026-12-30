package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"acquiring-gateway/internal/config"
	"acquiring-gateway/internal/gateway"
	"acquiring-gateway/internal/observability"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

const (
	httpReadHeaderTimeout = 5 * time.Second
	httpReadTimeout       = 15 * time.Second
	httpWriteTimeout      = 30 * time.Second
	httpIdleTimeout       = 60 * time.Second
	shutdownTimeout       = 10 * time.Second
	defaultAdminAddr      = ":9091"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := observability.InitTracer(ctx, "api-gateway")
	if err != nil {
		logger.Error("init tracer", "err", err)
		os.Exit(1)
	}
	defer func() {
		if shutErr := shutdownTracer(context.Background()); shutErr != nil {
			logger.Error("failed to shutdown tracer", "err", shutErr)
		}
	}()

	cfg := gateway.Config{
		ListenAddr:        config.EnvOr("GATEWAY_ADDR", config.DefaultGatewayAddr),
		LegacyURL:         config.EnvOr("LEGACY_URL", config.DefaultLegacyURL),
		NewPaymentsURL:    config.EnvOr("NEW_PAYMENTS_URL", config.DefaultNewPaymentsURL),
		MigratedMerchants: parseMerchants(config.EnvOr("MIGRATED_MERCHANTS", "")),
		GRPC:              gateway.DefaultGRPCClientConfig(),
	}

	gw, err := gateway.New(cfg, logger)
	if err != nil {
		logger.Error("create api gateway", "err", err)
		os.Exit(1)
	}
	defer func() {
		if closeErr := gw.Close(); closeErr != nil {
			logger.Error("failed to close gateway client", "err", closeErr)
		}
	}()

	httpMetrics := observability.NewHTTPMetrics(prometheus.DefaultRegisterer, "api-gateway")

	handler := otelhttp.NewHandler(
		httpMetrics.Middleware(gw.Handler()),
		"api-gateway",
	)

	server := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           handler,
		ReadHeaderTimeout: httpReadHeaderTimeout,
		ReadTimeout:       httpReadTimeout,
		WriteTimeout:      httpWriteTimeout,
		IdleTimeout:       httpIdleTimeout,
	}

	adminAddr := config.EnvOr("ADMIN_ADDR", defaultAdminAddr)
	adminSrv := observability.NewAdminServer(adminAddr, prometheus.DefaultGatherer, nil, false)

	go func() {
		logger.Info("admin server started (metrics, healthz)", "addr", adminAddr)
		if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("admin server failed", "err", err)
		}
	}()

	go func() {
		logger.Info("api gateway started",
			"addr", cfg.ListenAddr,
			"legacy_url", cfg.LegacyURL,
			"new_payments_url", cfg.NewPaymentsURL,
			"migrated_merchants", len(cfg.MigratedMerchants),
		)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("api gateway failed", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down api gateway")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", "err", err)
		os.Exit(1)
	}
	if err := adminSrv.Shutdown(shutdownCtx); err != nil {
		logger.Error("admin server shutdown failed", "err", err)
	}
	logger.Info("api gateway stopped")
}

func parseMerchants(raw string) map[string]struct{} {
	out := make(map[string]struct{})
	for _, part := range strings.Split(raw, ",") {
		id := strings.TrimSpace(part)
		if id == "" {
			continue
		}
		out[id] = struct{}{}
	}
	return out
}
