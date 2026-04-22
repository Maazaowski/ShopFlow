// Package rabbitmq provides AMQP 0-9-1 messaging via RabbitMQ.
//
// RabbitMQ vs. Kafka — the key interview distinction:
//
//   RabbitMQ (AMQP):
//     - Push-based: broker pushes messages to consumers
//     - Messages are deleted after acknowledgement (not a log)
//     - Rich routing: exchanges route to queues via binding keys
//     - Best for: task queues, RPC, complex routing, low-throughput workflows
//
//   Kafka:
//     - Pull-based: consumers poll the broker
//     - Messages are retained on disk (configurable)
//     - Simple routing: producers write to topics, consumers read partitions
//     - Best for: event streaming, high-throughput, event replay/sourcing
//
// Exchange types (critical for interviews):
//   - Direct:  routes to queue whose binding key == message routing key (point-to-point)
//   - Fanout:  routes to ALL bound queues, ignores routing key (broadcast)
//   - Topic:   routes by pattern matching on routing key (e.g. "order.#", "*.created")
//   - Headers: routes based on message headers, not routing key (rarely used)
package rabbitmq

import (
	"context"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/Maazaowski/ShopFlow/config"
	"go.uber.org/zap"
)

// Connection wraps an AMQP connection with reconnection logic.
type Connection struct {
	conn   *amqp.Connection
	ch     *amqp.Channel
	cfg    config.RabbitMQConfig
	logger *zap.Logger
}

// Connect establishes an AMQP connection and declares all exchanges/queues.
func Connect(cfg config.RabbitMQConfig, logger *zap.Logger) (*Connection, error) {
	conn, err := amqp.Dial(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("rabbitmq: dial: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("rabbitmq: open channel: %w", err)
	}

	c := &Connection{conn: conn, ch: ch, cfg: cfg, logger: logger}

	if err := c.setup(); err != nil {
		c.Close()
		return nil, err
	}

	return c, nil
}

// setup declares all exchanges and queues.
// Always declare before using — declarations are idempotent.
func (c *Connection) setup() error {
	// ── 1. Direct Exchange — for targeted notifications ───────────────────────
	// Messages with routing key "email" go to the email queue.
	if err := c.ch.ExchangeDeclare(
		"notifications.direct", // name
		"direct",               // type
		true,                   // durable: survives broker restart
		false,                  // auto-deleted: deleted when last consumer leaves
		false,                  // internal: can't be published to directly
		false,                  // no-wait
		nil,
	); err != nil {
		return fmt.Errorf("declare direct exchange: %w", err)
	}

	// ── 2. Fanout Exchange — broadcast to all subscribers ────────────────────
	// Routing key is ignored. All bound queues receive a copy.
	if err := c.ch.ExchangeDeclare(
		"notifications.fanout",
		"fanout",
		true, false, false, false, nil,
	); err != nil {
		return fmt.Errorf("declare fanout exchange: %w", err)
	}

	// ── 3. Topic Exchange — pattern-based routing ─────────────────────────────
	// Routing key: "order.created", "order.cancelled"
	// Binding key: "order.*" matches any single word after "order."
	//              "order.#" matches zero or more words after "order."
	if err := c.ch.ExchangeDeclare(
		"shopflow.events",
		"topic",
		true, false, false, false, nil,
	); err != nil {
		return fmt.Errorf("declare topic exchange: %w", err)
	}

	// ── Dead Letter Exchange (DLX) ────────────────────────────────────────────
	// Queues can specify a DLX; rejected/expired messages are routed there.
	if err := c.ch.ExchangeDeclare(
		"notifications.dlx",
		"direct",
		true, false, false, false, nil,
	); err != nil {
		return fmt.Errorf("declare DLX: %w", err)
	}

	// ── Declare Queues ────────────────────────────────────────────────────────

	// Main notification queue with DLX + TTL
	args := amqp.Table{
		"x-dead-letter-exchange":    "notifications.dlx",
		"x-dead-letter-routing-key": "dead",
		"x-message-ttl":             int32(30000), // 30 seconds TTL
		"x-max-length":              int32(10000), // max 10k messages
	}
	if _, err := c.ch.QueueDeclare(
		c.cfg.NotificationQueue,
		true,  // durable
		false, // auto-delete
		false, // exclusive: only this connection can use it
		false, // no-wait
		args,
	); err != nil {
		return fmt.Errorf("declare notification queue: %w", err)
	}

	// Dead Letter Queue
	if _, err := c.ch.QueueDeclare(
		c.cfg.DeadLetterQueue,
		true, false, false, false, nil,
	); err != nil {
		return fmt.Errorf("declare DLQ: %w", err)
	}

	// ── Bindings ──────────────────────────────────────────────────────────────

	// Bind notification queue to direct exchange with routing key "email"
	if err := c.ch.QueueBind(
		c.cfg.NotificationQueue, "email", "notifications.direct", false, nil,
	); err != nil {
		return fmt.Errorf("bind notification queue: %w", err)
	}

	// Bind DLQ to DLX with key "dead"
	if err := c.ch.QueueBind(
		c.cfg.DeadLetterQueue, "dead", "notifications.dlx", false, nil,
	); err != nil {
		return fmt.Errorf("bind DLQ: %w", err)
	}

	// ── QoS / Prefetch ────────────────────────────────────────────────────────
	// Prefetch = 1: only send one unacknowledged message per consumer at a time.
	// This is the "fair dispatch" pattern — prevents one slow consumer from
	// hoarding messages while others are idle.
	return c.ch.Qos(1, 0, false)
}

// Channel returns the underlying AMQP channel.
func (c *Connection) Channel() *amqp.Channel {
	return c.ch
}

// Close cleanly shuts down channel and connection.
func (c *Connection) Close() {
	if c.ch != nil {
		_ = c.ch.Close()
	}
	if c.conn != nil {
		_ = c.conn.Close()
	}
}

// NotifyClose returns the channel that fires when the AMQP connection drops.
// Use this to implement reconnection logic in long-running services.
func (c *Connection) NotifyClose() chan *amqp.Error {
	return c.conn.NotifyClose(make(chan *amqp.Error, 1))
}

// Reconnect re-establishes the connection. Call when NotifyClose fires.
func Reconnect(cfg config.RabbitMQConfig, logger *zap.Logger, maxAttempts int) (*Connection, error) {
	var conn *Connection
	var err error

	for i := 1; i <= maxAttempts; i++ {
		conn, err = Connect(cfg, logger)
		if err == nil {
			logger.Info("rabbitmq: reconnected", zap.Int("attempt", i))
			return conn, nil
		}
		logger.Warn("rabbitmq: reconnect attempt failed",
			zap.Int("attempt", i),
			zap.Error(err),
		)
		// Exponential backoff capped at 30 seconds
		backoff := time.Duration(i*i) * time.Second
		if backoff > 30*time.Second {
			backoff = 30 * time.Second
		}
		time.Sleep(backoff)
	}
	return nil, fmt.Errorf("rabbitmq: failed to reconnect after %d attempts: %w", maxAttempts, err)
}

// contextKey for amqp context usage
type contextKey struct{}
var channelKey = contextKey{}

// WithChannel injects the AMQP channel into a context (useful for handlers).
func WithChannel(ctx context.Context, ch *amqp.Channel) context.Context {
	return context.WithValue(ctx, channelKey, ch)
}
