// Package postgres wraps pgx/v5 with connection-pool management.
//
// Key interview concepts demonstrated here:
//   - Connection pooling (MaxOpenConns / MaxIdleConns prevent resource exhaustion)
//   - pgxpool for concurrent query execution without lock contention
//   - Ping on startup to fail fast rather than at first query time
package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/Maazaowski/ShopFlow/config"
)

// DB is a thin wrapper so callers only see our interface, not the raw pool.
type DB struct {
	Pool *pgxpool.Pool
}

// Connect opens a pgx connection pool and validates it with a Ping.
// Always call Close() when done (usually via defer in main).
func Connect(ctx context.Context, cfg config.PostgresConfig) (*DB, error) {
	poolCfg, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("postgres: parse DSN: %w", err)
	}

	// ── Pool tuning ──────────────────────────────────────────────────────────
	// MaxConns caps the total connections to the server.
	// MinConns keeps a few connections warm so the first requests don't stall.
	// MaxConnLifetime rotates connections to avoid stale/broken TCP sessions.
	poolCfg.MaxConns = int32(cfg.MaxOpenConns)
	poolCfg.MinConns = int32(cfg.MaxIdleConns)
	poolCfg.MaxConnLifetime = 30 * time.Minute
	poolCfg.MaxConnIdleTime = 5 * time.Minute
	poolCfg.HealthCheckPeriod = 1 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("postgres: create pool: %w", err)
	}

	// Fail fast: verify we can actually reach the database.
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres: ping failed: %w", err)
	}

	return &DB{Pool: pool}, nil
}

// Close releases all pool connections gracefully.
func (db *DB) Close() {
	db.Pool.Close()
}
