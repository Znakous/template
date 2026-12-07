//go:generate go tool mockgen -source dlq.go -destination dlq_mocks_test.go -package tripcommand -mock_names messagePublisher=MockmessagePublisher
package tripcommand

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/Znakous/template/internal/infra/kafka"
)

type messagePublisher interface {
	Publish(context.Context, kafka.Message) error
}

type DeadLetterPublisher struct {
	producer messagePublisher
	topic    string
	logger   *slog.Logger
	metrics  interface {
		CommandConsumed(context.Context, string)
	}
}

func NewDeadLetterPublisher(
	producer messagePublisher,
	topic string,
	logger *slog.Logger,
	metrics interface {
		CommandConsumed(context.Context, string)
	},
) *DeadLetterPublisher {
	return &DeadLetterPublisher{producer: producer, topic: topic, logger: logger, metrics: metrics}
}

func (p *DeadLetterPublisher) Publish(ctx context.Context, original kafka.Message, cause error) error {
	message := kafka.Message{
		Topic:   p.topic,
		Key:     original.Key,
		Value:   original.Value,
		Headers: append([]kafka.Header(nil), original.Headers...),
	}
	message.Headers = append(message.Headers,
		kafka.Header{Key: "dlq.reason", Value: []byte("processing_failed")},
		kafka.Header{Key: "dlq.error", Value: []byte(cause.Error())},
		kafka.Header{Key: "dlq.original_topic", Value: []byte(original.Topic)},
		kafka.Header{Key: "dlq.original_partition", Value: []byte(strconv.Itoa(original.Partition))},
		kafka.Header{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(original.Offset, 10))},
		kafka.Header{Key: "dlq.occurred_at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
	)
	if err := p.producer.Publish(ctx, message); err != nil {
		fields := messageLogFields(original)
		fields = append(fields,
			slog.String("topic", original.Topic),
			slog.Int("partition", original.Partition),
			slog.Int64("offset", original.Offset),
			slog.Any("error", fmt.Errorf("publish to %s: %w", p.topic, err)),
		)
		p.logger.LogAttrs(ctx, slog.LevelError, "publish Kafka command to DLQ failed", fields...)
		return err
	}
	p.metrics.CommandConsumed(ctx, "dlq")
	fields := messageLogFields(original)
	fields = append(fields,
		slog.String("topic", original.Topic),
		slog.Int("partition", original.Partition),
		slog.Int64("offset", original.Offset),
		slog.String("reason", "processing_failed"),
		slog.Any("error", cause),
	)
	p.logger.LogAttrs(ctx, slog.LevelError, "Kafka command moved to DLQ", fields...)
	return nil
}

func messageLogFields(message kafka.Message) []slog.Attr {
	return []slog.Attr{
		slog.String("message_key", string(message.Key)),
		slog.String("payload", string(message.Value)),
	}
}
