// Package kafka provides Kafka producer and consumer implementations.
//
// Key interview concepts — Kafka architecture:
//   - Broker: a single Kafka server node
//   - Topic: a named stream of records, split into Partitions
//   - Partition: ordered, immutable log; the unit of parallelism
//   - Offset: position of a record within a partition (monotonically increasing)
//   - Producer: writes records; can choose partition via key hash or round-robin
//   - Consumer Group: multiple consumers sharing topic partitions (each partition
//     goes to exactly one consumer in the group → horizontal scaling)
//   - At-least-once vs. Exactly-once delivery semantics
//   - Acknowledgement levels: acks=0 (fire-and-forget), acks=1 (leader only),
//     acks=all (leader + all in-sync replicas — strongest durability guarantee)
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

// Producer wraps kafka-go's Writer with application-level helpers.
type Producer struct {
	writer *kafka.Writer
	logger *zap.Logger
}

// NewProducer creates a Kafka producer (writer).
//
// Balancer: LeastBytes routes each message to the partition with the least
// buffered data. For ordering guarantees use RoundRobin or Hash (same key
// always goes to the same partition).
func NewProducer(cfg config.KafkaConfig, logger *zap.Logger) *Producer {
	writer := &kafka.Writer{
		Addr:  kafka.TCP(cfg.Brokers...),
		Topic: cfg.OrderTopic,

		// Balancer determines partition selection strategy.
		// Hash: same key → same partition → guaranteed ordering per key.
		// RoundRobin: evenly distributes, no ordering guarantee.
		Balancer: &kafka.Hash{},

		// RequiredAcks: RequireAll = leader + all in-sync replicas must ack.
		// Most durable; use RequireOne (leader only) for higher throughput.
		RequiredAcks: kafka.RequireAll,

		// Batching: accumulate messages for up to BatchTimeout before flushing.
		// Higher BatchSize / BatchTimeout = higher throughput, higher latency.
		BatchSize:    100,
		BatchTimeout: 10 * time.Millisecond,

		// Async=false means WriteMessages blocks until ack is received.
		// Async=true gives higher throughput but you lose write confirmation.
		Async: false,

		// Compression reduces network I/O at the cost of CPU.
		Compression: kafka.Snappy,

		WriteTimeout: 10 * time.Second,
		ReadTimeout:  10 * time.Second,

		// ErrorLogger lets kafka-go internal errors surface via zap.
		ErrorLogger: kafka.LoggerFunc(func(msg string, args ...interface{}) {
			logger.Error(fmt.Sprintf(msg, args...))
		}),
	}

	return &Producer{writer: writer, logger: logger}
}

// PublishOrderEvent serialises an OrderEvent and writes it to Kafka.
//
// The message Key is the order ID — this ensures all events for the same
// order go to the same partition, preserving event ordering per order.
func (p *Producer) PublishOrderEvent(ctx context.Context, event domain.OrderEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("kafka: marshal order event: %w", err)
	}

	msg := kafka.Message{
		// Key = order ID → consistent partition routing
		Key:   []byte(event.Order.ID.String()),
		Value: payload,
		// Headers carry metadata without touching the message body
		Headers: []kafka.Header{
			{Key: "event-type", Value: []byte(event.EventType)},
			{Key: "content-type", Value: []byte("application/json")},
		},
		Time: time.Now(),
	}

	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		p.logger.Error("kafka: publish order event failed",
			zap.String("order_id", event.Order.ID.String()),
			zap.Error(err),
		)
		return fmt.Errorf("kafka: write message: %w", err)
	}

	p.logger.Info("kafka: order event published",
		zap.String("order_id", event.Order.ID.String()),
		zap.String("event_type", event.EventType),
	)
	return nil
}

// PublishBatch writes multiple messages in one call — more efficient than
// calling WriteMessages repeatedly (one network round-trip vs. N).
func (p *Producer) PublishBatch(ctx context.Context, events []domain.OrderEvent) error {
	msgs := make([]kafka.Message, 0, len(events))
	for _, event := range events {
		payload, err := json.Marshal(event)
		if err != nil {
			return fmt.Errorf("marshal event %s: %w", event.EventID, err)
		}
		msgs = append(msgs, kafka.Message{
			Key:   []byte(event.Order.ID.String()),
			Value: payload,
		})
	}
	return p.writer.WriteMessages(ctx, msgs...)
}

// Close flushes pending messages and closes the writer.
func (p *Producer) Close() error {
	return p.writer.Close()
}
