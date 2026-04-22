// Package redis wraps go-redis/v9 with connection management.
//
// Interview concepts:
//   - Redis as a cache vs. as a primary store (never only Redis for critical data)
//   - go-redis v9 uses context everywhere — supports timeouts on every op
//   - Connection pool is managed automatically by the client
package redis

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/Maazaowski/ShopFlow/config"
)

// Client wraps the go-redis client.
type Client struct {
	rdb *redis.Client
}

// Connect creates and validates a Redis connection.
func Connect(ctx context.Context, cfg config.RedisConfig) (*Client, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.Addr,
		Password: cfg.Password,
		DB:       cfg.DB,

		// Pool settings — important for high-concurrency APIs
		PoolSize:     10,
		MinIdleConns: 2,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
	})

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if err := rdb.Ping(pingCtx).Err(); err != nil {
		return nil, fmt.Errorf("redis: ping failed: %w", err)
	}

	return &Client{rdb: rdb}, nil
}

func (c *Client) Close() error {
	return c.rdb.Close()
}
