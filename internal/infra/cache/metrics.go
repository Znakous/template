package cache

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type instrumentMetrics struct {
	requests  metric.Int64Counter
	evictions metric.Int64Counter
}

func newMetrics(size func() int64) (*instrumentMetrics, error) {
	meter := otel.Meter("trip-service")
	instruments := &instrumentMetrics{}
	var err error
	if instruments.requests, err = meter.Int64Counter("tripgo.cache.requests"); err != nil {
		return nil, fmt.Errorf("create trip cache requests instrument: %w", err)
	}
	if instruments.evictions, err = meter.Int64Counter("tripgo.cache.evictions"); err != nil {
		return nil, fmt.Errorf("create trip cache evictions instrument: %w", err)
	}
	if _, err := meter.Int64ObservableGauge(
		"tripgo.cache.size",
		metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
			observer.Observe(size())
			return nil
		}),
	); err != nil {
		return nil, fmt.Errorf("create trip cache size instrument: %w", err)
	}
	return instruments, nil
}

func (m *instrumentMetrics) request(ctx context.Context, result string) {
	m.requests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (m *instrumentMetrics) eviction(ctx context.Context, reason string) {
	m.evictions.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
}
