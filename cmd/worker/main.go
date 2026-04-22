// cmd/worker — background worker that consumes from Kafka and RabbitMQ.
//
// This process:
//   1. Consumes order events from Kafka → updates order status
//   2. Consumes notification events from RabbitMQ → sends email/SMS
//
// Can be scaled independently from the API server.
// Multiple replicas form a Kafka consumer group (each gets different partitions).
package main

import (
	"context"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"go.uber.org/zap"

	"github.com/Maazaowski/ShopFlow/config"
	"github.com/Maazaowski/ShopFlow/internal/broker/kafka"
	"github.com/Maazaowski/ShopFlow/internal/broker/rabbitmq"
	"github.com/Maazaowski/ShopFlow/internal/database/postgres"
	"github.com/Maazaowski/ShopFlow/internal/domain"
)

func main() {
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	cfg, err := config.Load()
	if err != nil {
		logger.Fatal("load config", zap.Error(err))
	}

	ctx, cancel := context.WithCancel(context.Background())

	db, err := postgres.Connect(ctx, cfg.Postgres)
	if err != nil {
		logger.Fatal("postgres connect", zap.Error(err))
	}
	defer db.Close()

	orderRepo := postgres.NewOrderRepository(db)

	// ── Kafka Consumer ────────────────────────────────────────────────────────
	kafkaConsumer := kafka.NewConsumer(cfg.Kafka, logger)
	defer kafkaConsumer.Close()

	// ── RabbitMQ Consumer ─────────────────────────────────────────────────────
	rabbitConn, err := rabbitmq.Connect(cfg.RabbitMQ, logger)
	if err != nil {
		logger.Fatal("rabbitmq connect", zap.Error(err))
	}
	defer rabbitConn.Close()

	rabbitConsumer := rabbitmq.NewNotificationConsumer(rabbitConn, logger)

	// ── Run consumers concurrently ────────────────────────────────────────────
	var wg sync.WaitGroup

	// Kafka worker goroutine
	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("kafka consumer starting")
		if err := kafkaConsumer.Consume(ctx, orderEventHandler(orderRepo, logger)); err != nil {
			logger.Error("kafka consumer error", zap.Error(err))
		}
	}()

	// RabbitMQ notification worker goroutine
	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("rabbitmq consumer starting")
		if err := rabbitConsumer.Consume(ctx, cfg.RabbitMQ.NotificationQueue, notificationHandler(logger)); err != nil {
			logger.Error("rabbitmq consumer error", zap.Error(err))
		}
	}()

	// ── Graceful shutdown ─────────────────────────────────────────────────────
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("worker: shutdown signal received, draining consumers...")
	cancel() // tells all consumers to stop after current message

	wg.Wait()
	logger.Info("worker: all consumers stopped")
}

// orderEventHandler processes Kafka order events.
// Updates the order status in Postgres based on the event type.
func orderEventHandler(repo *postgres.OrderRepository, logger *zap.Logger) kafka.MessageHandler {
	return func(ctx context.Context, event domain.OrderEvent) error {
		logger.Info("kafka: processing order event",
			zap.String("event_type", event.EventType),
			zap.String("order_id", event.Order.ID.String()),
		)

		// Map event type to next status
		statusMap := map[string]domain.OrderStatus{
			"order.created":  domain.OrderStatusConfirmed,
			"order.paid":     domain.OrderStatusProcessing,
			"order.shipped":  domain.OrderStatusShipped,
			"order.delivered": domain.OrderStatusDelivered,
		}

		newStatus, ok := statusMap[event.EventType]
		if !ok {
			logger.Warn("kafka: unknown event type, skipping", zap.String("type", event.EventType))
			return nil // not an error — ack and move on
		}

		if err := repo.UpdateStatus(ctx, event.Order.ID, newStatus); err != nil {
			return err // will trigger retry logic in the consumer
		}

		logger.Info("kafka: order status updated",
			zap.String("order_id", event.Order.ID.String()),
			zap.String("new_status", string(newStatus)),
		)
		return nil
	}
}

// notificationHandler processes RabbitMQ notification events.
// In production this would call an email/SMS provider API.
func notificationHandler(logger *zap.Logger) rabbitmq.NotificationHandler {
	return func(ctx context.Context, event domain.NotificationEvent) error {
		logger.Info("rabbitmq: sending notification",
			zap.String("channel", event.Channel),
			zap.String("to", event.To),
			zap.String("subject", event.Subject),
		)

		// Simulate sending (replace with real email/SMS client)
		switch event.Channel {
		case "email":
			logger.Info("email: sent", zap.String("to", event.To), zap.String("subject", event.Subject))
		case "sms":
			logger.Info("sms: sent", zap.String("to", event.To))
		default:
			logger.Warn("unknown notification channel", zap.String("channel", event.Channel))
		}

		return nil
	}
}
