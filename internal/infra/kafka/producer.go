package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

type Header struct {
	Key   string
	Value []byte
}

type Message struct {
	Topic     string
	Partition int
	Offset    int64
	Key       []byte
	Value     []byte
	Time      time.Time
	Headers   []Header
	record    *kgo.Record
}

type Producer struct {
	client  *kgo.Client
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
) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	)
	if err != nil {
		return nil, fmt.Errorf("create franz-go producer: %w", err)
	}
	return &Producer{
		client:  client,
		timeout: requestTimeout,
		metrics: metrics,
	}, nil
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

	headers := newHeaderCarrier(message.Headers).Inject(ctx)
	recordHeaders := make([]kgo.RecordHeader, len(headers))
	for i, header := range headers {
		recordHeaders[i] = kgo.RecordHeader{Key: header.Key, Value: header.Value}
	}
	started := time.Now()
	defer func() {
		p.metrics.PublishDuration(ctx, message.Topic, time.Since(started))
	}()
	record := &kgo.Record{
		Topic:     message.Topic,
		Key:       message.Key,
		Value:     message.Value,
		Timestamp: message.Time,
		Headers:   recordHeaders,
	}
	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())
		return fmt.Errorf("write Kafka message to %q: %w", message.Topic, err)
	}
	return nil
}

func (p *Producer) Close() error {
	p.client.Close()
	return nil
}
