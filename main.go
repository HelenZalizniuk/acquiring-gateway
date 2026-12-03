package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	"acquiring-gateway/internal/config"
	"acquiring-gateway/internal/db"
	"acquiring-gateway/internal/repository"
	"acquiring-gateway/internal/service"
	httpTransport "acquiring-gateway/internal/transport/http"
)

const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 10 * time.Second
	idleTimeout       = 60 * time.Second
)

func main() {
	ctx := context.Background()

	dbURL, err := config.RequireEnv("DATABASE_URL")
	if err != nil {
		slog.Error("load database config", "err", err)
		os.Exit(1)
	}

	pool, err := db.NewPool(ctx, dbURL)
	if err != nil {
		slog.Error("connect to database", "err", err)
		os.Exit(1)
	}
	defer pool.Close()
	slog.Info("connected to PostgreSQL")

	repo := repository.NewPaymentRepository(pool)
	paymentSvc := service.NewPaymentService(repo)
	paymentHandler := httpTransport.NewPaymentHandler(paymentSvc)

	mux := http.NewServeMux()
	paymentHandler.RegisterRoutes(mux)

	addr := config.EnvOr("HTTP_ADDR", config.DefaultHTTPAddr)
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}

	slog.Info("HTTP server started", "addr", addr)
	if err := srv.ListenAndServe(); err != nil {
		slog.Error("HTTP server stopped", "err", err)
		os.Exit(1)
	}
}
