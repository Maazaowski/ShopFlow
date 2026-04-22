// RabbitMQ consumer — acknowledgement strategies and graceful shutdown.
//
// Acknowledgement modes (critical interview topic):
//   - Auto-ack (auto=true): broker removes message immediately on delivery.
//     Risk: if consumer crashes before processing, message is lost.
//   - Manual ack (auto=false): consumer calls Ack/Nack after processing.
//     Ack  → message deleted from queue
//     Nack → message requeued (requeue=true) or sent to DLX (requeue=false)
//     Reject is like Nack but for a single message
package rabbitmq

import (
	"context"
	"encoding/json"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/Maazaowski/ShopFlow/internal/domain"
	"go.uber.org/zap"
)

// NotificationHandler processes a notification event.
type NotificationHandler func(ctx context.Context, event domain.NotificationEvent) error

// NotificationConsumer reads from the notification queue.
type NotificationConsumer struct {
	conn    *Connection
	logger  *zap.Logger
	maxRetry int
}

func NewNotificationConsumer(conn *Connection, logger *zap.Logger) *NotificationConsumer {
	return &NotificationConsumer{conn: conn, logger: logger, maxRetry: 3}
}

// Consume starts consuming messages from the queue.
// Runs until ctx is cancelled. Handles reconnection via the outer goroutine.
func (c *NotificationConsumer) Consume(ctx context.Context, queueName string, handler NotificationHandler) error {
	// Consume returns a Go channel that delivers AMQP deliveries.
	// consumer tag: unique ID for this consumer (useful for cancellation)
	msgs, err := c.conn.Channel().Consume(
		queueName,
		"notification-consumer", // consumer tag
		false,                   // auto-ack = false → manual ack
		false,                   // exclusive
		false,                   // no-local
		false,                   // no-wait
		nil,
	)
	if err != nil {
		return fmt.Errorf("rabbitmq: consume: %w", err)
	}

	c.logger.Info("rabbitmq: consumer started", zap.String("queue", queueName))

	for {
		select {
		case <-ctx.Done():
			c.logger.Info("rabbitmq: consumer stopping")
			return nil

		case msg, ok := <-msgs:
			if !ok {
				// Channel closed — connection dropped
				return fmt.Errorf("rabbitmq: delivery channel closed")
			}
			c.handleMessage(ctx, msg, handler)
		}
	}
}

// handleMessage processes one delivery with retry-aware ack/nack logic.
func (c *NotificationConsumer) handleMessage(
	ctx context.Context,
	msg amqp.Delivery,
	handler NotificationHandler,
) {
	var event domain.NotificationEvent
	if err := json.Unmarshal(msg.Body, &event); err != nil {
		c.logger.Error("rabbitmq: unmarshal failed — sending to DLQ",
			zap.Error(err),
		)
		// Nack without requeue → triggers DLX routing → lands in DLQ
		_ = msg.Nack(false, false)
		return
	}

	// Check how many times this message has been delivered (x-death header)
	deathCount := getDeathCount(msg)

	if err := handler(ctx, event); err != nil {
		c.logger.Warn("rabbitmq: handler failed",
			zap.String("to", event.To),
			zap.Int64("death_count", deathCount),
			zap.Error(err),
		)

		if deathCount >= int64(c.maxRetry) {
			// Too many retries — nack without requeue → goes to DLQ
			c.logger.Error("rabbitmq: max retries exceeded, sending to DLQ",
				zap.String("to", event.To),
			)
			_ = msg.Nack(false, false) // requeue=false → DLX
			return
		}

		// Nack with requeue=true → back on the queue for another attempt
		_ = msg.Nack(false, true)
		return
	}

	// Success — ack removes the message from the queue
	if err := msg.Ack(false); err != nil {
		c.logger.Error("rabbitmq: ack failed", zap.Error(err))
	}

	c.logger.Info("rabbitmq: message processed",
		zap.String("channel", event.Channel),
		zap.String("to", event.To),
	)
}

// getDeathCount reads the x-death header set by RabbitMQ on redelivery.
// This tracks how many times a message has been dead-lettered.
func getDeathCount(msg amqp.Delivery) int64 {
	xDeath, ok := msg.Headers["x-death"]
	if !ok {
		return 0
	}
	deaths, ok := xDeath.([]interface{})
	if !ok || len(deaths) == 0 {
		return 0
	}
	first, ok := deaths[0].(amqp.Table)
	if !ok {
		return 0
	}
	count, _ := first["count"].(int64)
	return count
}
