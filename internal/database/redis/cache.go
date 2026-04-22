// Redis cache patterns used in production APIs.
//
// Interview concepts covered:
//   - Cache-aside (lazy loading): read from cache first, populate on miss
//   - Write-through: update cache at same time as DB write
//   - TTL-based expiry to avoid stale data piling up
//   - Atomic operations with SETNX (SET if Not eXists) for distributed locks
//   - Pub/Sub for real-time event broadcasting
//   - Sorted sets for leaderboards / time-ordered data
//   - Lua scripts for atomic multi-key operations
package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

var ErrCacheMiss = errors.New("cache miss")

// ─── Generic cache operations ─────────────────────────────────────────────────

// Set serialises value to JSON and stores it with a TTL.
func (c *Client) Set(ctx context.Context, key string, value any, ttl time.Duration) error {
	b, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("cache set marshal: %w", err)
	}
	return c.rdb.Set(ctx, key, b, ttl).Err()
}

// Get deserialises the cached JSON into dest. Returns ErrCacheMiss on miss.
func (c *Client) Get(ctx context.Context, key string, dest any) error {
	val, err := c.rdb.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return ErrCacheMiss
	}
	if err != nil {
		return fmt.Errorf("cache get: %w", err)
	}
	return json.Unmarshal(val, dest)
}

// Delete removes one or more keys.
func (c *Client) Delete(ctx context.Context, keys ...string) error {
	return c.rdb.Del(ctx, keys...).Err()
}

// Invalidate is cache invalidation for a user's orders (pattern-delete).
// WARNING: SCAN is preferred over KEYS in production; KEYS blocks the server.
func (c *Client) InvalidatePattern(ctx context.Context, pattern string) error {
	var cursor uint64
	for {
		keys, nextCursor, err := c.rdb.Scan(ctx, cursor, pattern, 100).Result()
		if err != nil {
			return err
		}
		if len(keys) > 0 {
			if err := c.rdb.Del(ctx, keys...).Err(); err != nil {
				return err
			}
		}
		cursor = nextCursor
		if cursor == 0 {
			break
		}
	}
	return nil
}

// ─── Distributed lock (SETNX pattern) ────────────────────────────────────────

// AcquireLock tries to acquire a distributed lock for the given key.
// Returns true if the lock was acquired. Always call ReleaseLock when done.
//
// This is a simplified version. In production use Redlock (multi-node).
func (c *Client) AcquireLock(ctx context.Context, lockKey, value string, ttl time.Duration) (bool, error) {
	// SET key value NX EX ttl — atomic: only sets if key doesn't exist
	ok, err := c.rdb.SetNX(ctx, lockKey, value, ttl).Result()
	if err != nil {
		return false, fmt.Errorf("acquire lock: %w", err)
	}
	return ok, nil
}

// ReleaseLock releases the lock using a Lua script for atomicity.
// The script checks that the caller owns the lock before deleting it,
// preventing a race where TTL expires and another process acquires it.
func (c *Client) ReleaseLock(ctx context.Context, lockKey, value string) error {
	// Lua script: atomically check owner and delete
	script := redis.NewScript(`
		if redis.call("GET", KEYS[1]) == ARGV[1] then
			return redis.call("DEL", KEYS[1])
		else
			return 0
		end
	`)
	return script.Run(ctx, c.rdb, []string{lockKey}, value).Err()
}

// ─── Rate limiting (sliding window via sorted set) ────────────────────────────

// IsRateLimited checks if the given key has exceeded limit requests within window.
// Uses a sorted set where each member is a request timestamp.
// This is a classic interview question: sliding window rate limiter.
func (c *Client) IsRateLimited(ctx context.Context, key string, limit int, window time.Duration) (bool, error) {
	now := time.Now()
	windowStart := now.Add(-window)

	pipe := c.rdb.Pipeline()
	// Remove members older than the window
	pipe.ZRemRangeByScore(ctx, key, "0", fmt.Sprintf("%d", windowStart.UnixNano()))
	// Count remaining requests in window
	countCmd := pipe.ZCard(ctx, key)
	// Add the current request
	pipe.ZAdd(ctx, key, redis.Z{Score: float64(now.UnixNano()), Member: now.UnixNano()})
	// Set TTL so keys auto-expire
	pipe.Expire(ctx, key, window)

	if _, err := pipe.Exec(ctx); err != nil {
		return false, err
	}

	count := countCmd.Val()
	return count >= int64(limit), nil
}

// ─── Session store ────────────────────────────────────────────────────────────

// StoreSession saves a session hash with sub-fields (HSET).
// Redis Hashes are more memory-efficient than storing JSON for structured sessions.
func (c *Client) StoreSession(ctx context.Context, sessionID string, data map[string]string, ttl time.Duration) error {
	key := "session:" + sessionID

	pipe := c.rdb.Pipeline()
	pipe.HSet(ctx, key, toInterfaceMap(data))
	pipe.Expire(ctx, key, ttl)

	_, err := pipe.Exec(ctx)
	return err
}

// GetSession reads all fields of a session hash.
func (c *Client) GetSession(ctx context.Context, sessionID string) (map[string]string, error) {
	key := "session:" + sessionID
	result, err := c.rdb.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, err
	}
	if len(result) == 0 {
		return nil, ErrCacheMiss
	}
	return result, nil
}

// ─── Pub/Sub ──────────────────────────────────────────────────────────────────

// Publish sends a message to a Redis channel (used for real-time notifications).
func (c *Client) Publish(ctx context.Context, channel string, message any) error {
	b, err := json.Marshal(message)
	if err != nil {
		return err
	}
	return c.rdb.Publish(ctx, channel, b).Err()
}

// Subscribe listens on a channel and calls handler for each message.
// Runs until ctx is cancelled.
func (c *Client) Subscribe(ctx context.Context, channel string, handler func(payload []byte)) error {
	sub := c.rdb.Subscribe(ctx, channel)
	defer sub.Close()

	ch := sub.Channel()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-ch:
			if !ok {
				return nil
			}
			handler([]byte(msg.Payload))
		}
	}
}

// ─── Sorted set (leaderboard) ─────────────────────────────────────────────────

// IncrOrderCount atomically increments a user's order count in a sorted set.
// ZADD with INCR option is atomic — no need for a separate GET + SET.
func (c *Client) IncrOrderCount(ctx context.Context, userID string) error {
	return c.rdb.ZIncrBy(ctx, "leaderboard:orders", 1, userID).Err()
}

// TopOrderers returns the top N users by order count.
func (c *Client) TopOrderers(ctx context.Context, n int) ([]redis.Z, error) {
	return c.rdb.ZRevRangeWithScores(ctx, "leaderboard:orders", 0, int64(n-1)).Result()
}

// ─── helpers ─────────────────────────────────────────────────────────────────

func toInterfaceMap(m map[string]string) map[string]interface{} {
	out := make(map[string]interface{}, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
