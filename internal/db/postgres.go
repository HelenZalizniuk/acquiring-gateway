package db

import (
	"acquiring-gateway/internal/config"
	"context"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PoolConfig struct {
	MaxConns              int32
	MinConns              int32
	MaxConnLifetime       time.Duration
	MaxConnLifetimeJitter time.Duration
	MaxConnIdleTime       time.Duration
	HealthCheckPeriod     time.Duration
}

func clampInt32(v int, fallback int32) int32 {
	if v < 0 || v > math.MaxInt32 {
		return fallback
	}
	return int32(v)
}

func PoolConfigFromEnv() PoolConfig {
	return PoolConfig{
		MaxConns:              clampInt32(config.EnvInt("PG_POOL_MAX_CONNS", 15), 15),
		MinConns:              clampInt32(config.EnvInt("PG_POOL_MIN_CONNS", 2), 2),
		MaxConnLifetime:       config.EnvDuration("PG_POOL_MAX_CONN_LIFETIME", 30*time.Minute),
		MaxConnLifetimeJitter: config.EnvDuration("PG_POOL_MAX_CONN_JITTER", 3*time.Minute),
		MaxConnIdleTime:       config.EnvDuration("PG_POOL_MAX_CONN_IDLE_TIME", 5*time.Minute),
		HealthCheckPeriod:     config.EnvDuration("PG_POOL_HEALTH_CHECK_PERIOD", 30*time.Second),
	}
}

// NewPool opens a tuned PostgreSQL connection pool and verifies it with Ping.
func NewPool(ctx context.Context, connString string) (*pgxpool.Pool, error) {
	return NewPoolWithConfig(ctx, connString, PoolConfigFromEnv())
}

func NewPoolWithConfig(ctx context.Context, connString string, poolCfg PoolConfig) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return nil, fmt.Errorf("parse postgres config: %w", err)
	}

	cfg.MaxConns = poolCfg.MaxConns
	cfg.MinConns = poolCfg.MinConns
	cfg.MaxConnLifetime = poolCfg.MaxConnLifetime
	cfg.MaxConnLifetimeJitter = poolCfg.MaxConnLifetimeJitter
	cfg.MaxConnIdleTime = poolCfg.MaxConnIdleTime
	cfg.HealthCheckPeriod = poolCfg.HealthCheckPeriod

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	return pool, nil
}
