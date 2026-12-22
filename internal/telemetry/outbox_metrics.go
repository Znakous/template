package telemetry

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type OutboxMetrics struct {
	pending   metric.Int64Gauge
	published metric.Int64Counter
	age       metric.Float64Histogram
}

func NewOutboxMetrics() (*OutboxMetrics, error) {
	meter := otel.Meter("trip-service")
	metrics := &OutboxMetrics{}
	var err error
	if metrics.pending, err = meter.Int64Gauge("tripgo.outbox.pending", metric.WithUnit("{event}")); err != nil {
		return nil, fmt.Errorf("create pending outbox gauge: %w", err)
	}
	if metrics.published, err = meter.Int64Counter("tripgo.outbox.published", metric.WithUnit("{event}")); err != nil {
		return nil, fmt.Errorf("create published outbox counter: %w", err)
	}
	if metrics.age, err = meter.Float64Histogram("tripgo.outbox.age", metric.WithUnit("s")); err != nil {
		return nil, fmt.Errorf("create outbox age histogram: %w", err)
	}
	return metrics, nil
}

func (m *OutboxMetrics) Pending(ctx context.Context, count int64) {
	m.pending.Record(ctx, count)
}

func (m *OutboxMetrics) Published(ctx context.Context, result string) {
	m.published.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (m *OutboxMetrics) Age(ctx context.Context, oldestAge time.Duration) {
	m.age.Record(ctx, oldestAge.Seconds())
}
