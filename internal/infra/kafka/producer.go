package kafka

import (
	"context"
	"fmt"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

type Message = kafkago.Message
type Header = kafkago.Header

type Producer struct {
	writer  *kafkago.Writer
	metrics interface {
		PublishDuration(context.Context, string, time.Duration)
	}
}

func NewProducer(
	brokers []string,
	metrics interface {
		PublishDuration(context.Context, string, time.Duration)
	},
) *Producer {
	return &Producer{
		writer: &kafkago.Writer{
			Addr:         kafkago.TCP(brokers...),
			Balancer:     &kafkago.Hash{},
			RequiredAcks: kafkago.RequireAll,
		},
		metrics: metrics,
	}
}

func (p *Producer) Publish(ctx context.Context, message Message) error {
	started := time.Now()
	defer func() {
		p.metrics.PublishDuration(ctx, message.Topic, time.Since(started))
	}()
	if err := p.writer.WriteMessages(ctx, message); err != nil {
		return fmt.Errorf("write Kafka message to %q: %w", message.Topic, err)
	}
	return nil
}

func (p *Producer) Close() error {
	if err := p.writer.Close(); err != nil {
		return fmt.Errorf("close Kafka producer: %w", err)
	}
	return nil
}
