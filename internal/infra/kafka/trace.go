package kafka

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

type headerCarrier struct {
	headers []Header
}

func (c *headerCarrier) Get(key string) string {
	for _, header := range c.headers {
		if strings.EqualFold(header.Key, key) {
			return string(header.Value)
		}
	}
	return ""
}

func (c *headerCarrier) Set(key, value string) {
	c.headers = setHeader(c.headers, key, []byte(value))
}

func (c *headerCarrier) Keys() []string {
	keys := make([]string, 0, len(c.headers))
	for _, header := range c.headers {
		keys = append(keys, header.Key)
	}
	return keys
}

func (c *headerCarrier) Inject(ctx context.Context) []Header {
	otel.GetTextMapPropagator().Inject(ctx, c)
	return c.headers
}

func newHeaderCarrier(headers []Header) *headerCarrier {
	return &headerCarrier{headers: append([]Header(nil), headers...)}
}

func setHeader(headers []Header, key string, value []byte) []Header {
	filtered := headers[:0]
	for _, header := range headers {
		if !strings.EqualFold(header.Key, key) {
			filtered = append(filtered, header)
		}
	}
	return append(filtered, Header{Key: strings.ToLower(key), Value: value})
}

func startConsumeSpan(ctx context.Context, message Message) (context.Context, trace.Span) {
	parent := otel.GetTextMapPropagator().Extract(ctx, newHeaderCarrier(message.Headers))
	return otel.Tracer("github.com/Znakous/template/internal/infra/kafka").Start(
		parent,
		"consume",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", message.Topic),
			attribute.Int64("messaging.kafka.partition", int64(message.Partition)),
			attribute.Int64("messaging.kafka.offset", message.Offset),
		),
	)
}

func recordConsumeError(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
}
