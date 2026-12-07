package kafka

import (
	"context"
	"fmt"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

type Message = kafkago.Message
type Header = kafkago.Header

type Producer struct {
	writer  *kafkago.Writer
	timeout time.Duration
	metrics interface {
		PublishDuration(context.Context, string, time.Duration)
	}
}

func NewProducer(
	brokers []string,
	requestTimeout time.Duration,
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
		timeout: requestTimeout,
		metrics: metrics,
	}
}

func (p *Producer) Publish(ctx context.Context, message Message) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	ctx, span := otel.Tracer("github.com/Znakous/template/internal/infra/kafka").Start(
		ctx,
		"publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", message.Topic),
		),
	)
	defer span.End()

	message.Headers = newHeaderCarrier(message.Headers).Inject(ctx)
	started := time.Now()
	defer func() {
		p.metrics.PublishDuration(ctx, message.Topic, time.Since(started))
	}()
	if err := p.writer.WriteMessages(ctx, message); err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())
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
