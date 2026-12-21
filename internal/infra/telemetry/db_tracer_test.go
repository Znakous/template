package telemetry

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

const sqlOperationSelect = "SELECT"

func TestDBQueryTracerRecordsMetricAndSpanAttributes(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	metricProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = metricProvider.Shutdown(context.Background()) })
	spanRecorder := tracetest.NewSpanRecorder()
	traceProvider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder))
	t.Cleanup(func() { _ = traceProvider.Shutdown(context.Background()) })
	tracer, err := newDBQueryTracer(metricProvider.Meter(meterName), traceProvider)
	if err != nil {
		t.Fatal(err)
	}

	ctx, parent := traceProvider.Tracer("test").Start(context.Background(), "http request")
	queryCtx := tracer.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{
		SQL: "SELECT id FROM trips WHERE id = $1",
	})
	tracer.TraceQueryEnd(queryCtx, nil, pgx.TraceQueryEndData{Err: &pgconn.PgError{Code: "23505"}})
	parent.End()

	var collected metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &collected); err != nil {
		t.Fatal(err)
	}
	datapoint := findDBDurationDatapoint(t, collected)
	for key, want := range map[string]string{
		"db.operation.name":  sqlOperationSelect,
		"db.collection.name": "trips",
		"error.type":         "23505",
	} {
		if got := stringAttributeValue(datapoint.Attributes, key); got != want {
			t.Errorf("metric attribute %s = %q, want %q", key, got, want)
		}
	}

	var querySpan sdktrace.ReadOnlySpan
	for _, span := range spanRecorder.Ended() {
		if span.Name() == sqlOperationSelect {
			querySpan = span
			break
		}
	}
	if querySpan == nil {
		t.Fatal("database query span was not recorded")
	}
	for key, want := range map[string]string{
		"db.operation.name":  sqlOperationSelect,
		"db.collection.name": "trips",
		"error.type":         "23505",
	} {
		if got := stringAttributeSlice(querySpan.Attributes(), key); got != want {
			t.Errorf("span attribute %s = %q, want %q", key, got, want)
		}
	}
}

func findDBDurationDatapoint(t *testing.T, collected metricdata.ResourceMetrics) metricdata.HistogramDataPoint[float64] {
	t.Helper()
	for _, scope := range collected.ScopeMetrics {
		for _, current := range scope.Metrics {
			if current.Name != "db.client.operation.duration" {
				continue
			}
			histogram, ok := current.Data.(metricdata.Histogram[float64])
			if !ok || len(histogram.DataPoints) != 1 || histogram.DataPoints[0].Count != 1 {
				t.Fatalf("DB duration metric = %#v, want one histogram observation", current.Data)
			}
			return histogram.DataPoints[0]
		}
	}
	t.Fatal("DB duration metric was not collected")
	return metricdata.HistogramDataPoint[float64]{}
}

func stringAttributeValue(set attribute.Set, key string) string {
	value, ok := set.Value(attribute.Key(key))
	if !ok {
		return ""
	}
	return value.AsString()
}

func stringAttributeSlice(attrs []attribute.KeyValue, key string) string {
	for _, attr := range attrs {
		if string(attr.Key) == key {
			return attr.Value.AsString()
		}
	}
	return ""
}
