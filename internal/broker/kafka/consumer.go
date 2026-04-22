// Kafka consumer — consumer groups, offset management, and error handling.
//
// Interview concepts:
//   - Consumer Group: a group of consumers that collectively read a topic.
//     Each partition is assigned to exactly ONE consumer in the group.
//     Add consumers up to the number of partitions to scale horizontally.
//
//   - Offset commit strategies:
//       Auto-commit: convenient but risks reprocessing on crash (at-least-once)
//       Manual commit: commit only after successful processing (safer)
//
//   - Rebalancing: when a consumer joins/leaves, Kafka redistributes partitions.
//     During rebalance, no messages are processed. Minimise rebalance time by
//     processing quickly and committing offsets promptly.
//
//   - Dead Letter Queue (DLQ): messages that fail processing after N retries
//     are moved to a separate topic so they don't block the main consumer.
package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/Maazaowski/ShopFlow/config"
	"github.com/Maazaowski/ShopFlow/internal/domain"
	"go.uber.org/zap"
)

// MessageHandler is the function called for each Kafka message.
// Return an error to trigger retry / DLQ logic.
type MessageHandler func(ctx context.Context, event domain.OrderEvent) error

// Consumer wraps kafka-go's Reader.
type Consumer struct {
	reader    *kafka.Reader
	dlqWriter *kafka.Writer // Dead Letter Queue writer
	logger    *zap.Logger
	maxRetries int
}

// NewConsumer creates a Kafka consumer within a consumer group.
func NewConsumer(cfg config.KafkaConfig, logger *zap.Logger) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: cfg.Brokers,
		Topic:   cfg.OrderTopic,

		// GroupID enables consumer group mode.
		// Without GroupID each reader reads from offset 0 independently.
		GroupID: cfg.ConsumerGroup,

		// MinBytes / MaxBytes control how much data to fetch per request.
		// Larger values = fewer requests = higher throughput, more latency.
		MinBytes: 1e3,  // 1 KB
		MaxBytes: 10e6, // 10 MB

		// MaxWait: how long to wait for MinBytes before returning a fetch.
		MaxWait: 500 * time.Millisecond,

		// CommitInterval: interval between auto-commits of offsets.
		// Set to 0 to disable auto-commit (manual commit only).
		CommitInterval: 0, // we commit manually after processing

		// StartOffset: where to start reading when the group has no committed offset.
		// kafka.FirstOffset = from the beginning (good for replaying history)
		// kafka.LastOffset  = from now (skip old messages)
		StartOffset: kafka.LastOffset,

		// Dialer with TLS would go here for production
	})

	// DLQ writer — routes failed messages to a separate topic
	dlqWriter := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Topic:        cfg.OrderTopic + ".dlq",
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireOne,
	}

	return &Consumer{
		reader:     reader,
		dlqWriter:  dlqWriter,
		logger:     logger,
		maxRetries: 3,
	}
}

// Consume reads messages in a loop and dispatches them to handler.
// Runs until ctx is cancelled (e.g., on SIGTERM).
func (c *Consumer) Consume(ctx context.Context, handler MessageHandler) error {
	c.logger.Info("kafka consumer: starting", zap.String("group", c.reader.Config().GroupID))

	for {
		// FetchMessage blocks until a message is available or ctx is done.
		// Does NOT commit the offset — we do that after successful processing.
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				c.logger.Info("kafka consumer: context cancelled, stopping")
				return nil
			}
			return fmt.Errorf("kafka: fetch message: %w", err)
		}

		c.logger.Debug("kafka: received message",
			zap.String("topic", msg.Topic),
			zap.Int("partition", msg.Partition),
			zap.Int64("offset", msg.Offset),
		)

		// Process with retry logic
		if err := c.processWithRetry(ctx, msg, handler); err != nil {
			// After all retries exhausted, send to DLQ and commit offset
			// so the consumer doesn't get stuck on a poison pill message.
			c.logger.Error("kafka: moving message to DLQ after retries",
				zap.Int64("offset", msg.Offset),
				zap.Error(err),
			)
			c.sendToDLQ(ctx, msg, err)
		}

		// Commit the offset — tells Kafka this message was handled.
		// If the process crashes before commit, the message is redelivered
		// (at-least-once semantics).
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			c.logger.Error("kafka: commit failed", zap.Error(err))
		}
	}
}

// processWithRetry runs handler with exponential backoff.
func (c *Consumer) processWithRetry(ctx context.Context, msg kafka.Message, handler MessageHandler) error {
	var event domain.OrderEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return fmt.Errorf("unmarshal event: %w", err)
	}

	var lastErr error
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		if attempt > 0 {
			// Exponential backoff: 100ms, 200ms, 400ms
			backoff := time.Duration(100*(1<<attempt)) * time.Millisecond
			c.logger.Warn("kafka: retrying message",
				zap.Int("attempt", attempt),
				zap.Duration("backoff", backoff),
			)
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		if lastErr = handler(ctx, event); lastErr == nil {
			return nil // success
		}
	}
	return fmt.Errorf("all %d retries failed: %w", c.maxRetries, lastErr)
}

// sendToDLQ writes the original raw message to the dead letter topic,
// preserving the original payload for debugging or manual replay.
func (c *Consumer) sendToDLQ(ctx context.Context, msg kafka.Message, processingErr error) {
	dlqMsg := kafka.Message{
		Key:   msg.Key,
		Value: msg.Value,
		Headers: append(msg.Headers,
			kafka.Header{Key: "dlq-reason", Value: []byte(processingErr.Error())},
			kafka.Header{Key: "original-topic", Value: []byte(msg.Topic)},
			kafka.Header{Key: "original-partition", Value: []byte(fmt.Sprintf("%d", msg.Partition))},
			kafka.Header{Key: "original-offset", Value: []byte(fmt.Sprintf("%d", msg.Offset))},
		),
	}

	dlqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if err := c.dlqWriter.WriteMessages(dlqCtx, dlqMsg); err != nil {
		c.logger.Error("kafka: failed to write to DLQ", zap.Error(err))
	}
}

// Close gracefully shuts down the consumer and DLQ writer.
func (c *Consumer) Close() error {
	_ = c.dlqWriter.Close()
	return c.reader.Close()
}
