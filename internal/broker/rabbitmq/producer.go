// RabbitMQ producer — publishing to different exchange types.
package rabbitmq

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/Maazaowski/ShopFlow/internal/domain"
	"go.uber.org/zap"
)

// Publisher sends messages to RabbitMQ exchanges.
type Publisher struct {
	conn   *Connection
	logger *zap.Logger
}

func NewPublisher(conn *Connection, logger *zap.Logger) *Publisher {
	return &Publisher{conn: conn, logger: logger}
}

// PublishNotification sends a notification to the direct exchange.
// routingKey: "email" or "sms" — routes to matching bound queues.
func (p *Publisher) PublishNotification(ctx context.Context, event domain.NotificationEvent) error {
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}

	return p.conn.Channel().PublishWithContext(ctx,
		"notifications.direct", // exchange
		event.Channel,          // routing key: "email" | "sms"
		false,                  // mandatory: return if no queue matches
		false,                  // immediate: return if no consumer ready
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent, // survive broker restart
			Timestamp:    time.Now(),
			Body:         body,
			// MessageId for deduplication / tracing
			MessageId: fmt.Sprintf("%s-%d", event.To, time.Now().UnixNano()),
		},
	)
}

// Broadcast publishes to the fanout exchange — all bound queues receive a copy.
// Useful for: invalidating caches on multiple nodes, real-time dashboards.
func (p *Publisher) Broadcast(ctx context.Context, event any) error {
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}

	return p.conn.Channel().PublishWithContext(ctx,
		"notifications.fanout",
		"", // routing key is ignored for fanout
		false, false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Transient, // speed over durability for broadcasts
			Body:         body,
		},
	)
}

// PublishEvent routes to the topic exchange using a dotted routing key.
// e.g. routingKey="order.created" — matches bindings "order.*" and "order.#"
func (p *Publisher) PublishEvent(ctx context.Context, routingKey string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	err = p.conn.Channel().PublishWithContext(ctx,
		"shopflow.events", // topic exchange
		routingKey,        // e.g. "order.created", "order.payment.failed"
		false, false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
			Headers: amqp.Table{
				"routing-key": routingKey,
			},
		},
	)
	if err != nil {
		p.logger.Error("rabbitmq: publish event failed",
			zap.String("routing_key", routingKey),
			zap.Error(err),
		)
	}
	return err
}
