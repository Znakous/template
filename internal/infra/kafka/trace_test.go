package kafka

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestKafkaHeadersContinuePublishTrace(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previousProvider := otel.GetTracerProvider()
	previousPropagator := otel.GetTextMapPropagator()
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		otel.SetTextMapPropagator(previousPropagator)
		_ = provider.Shutdown(context.Background())
	})

	publishCtx, publishSpan := provider.Tracer("test").Start(context.Background(), "publish")
	headers := newHeaderCarrier([]Header{{Key: "event_type", Value: []byte("trip.completed")}}).Inject(publishCtx)
	publishSpan.End()

	_, consumeSpan := startConsumeSpan(context.Background(), Message{
		Topic: "trip.events.v1", Headers: headers,
	})
	consumeSpan.End()
	published := publishSpan.SpanContext()
	var consumeParent trace.SpanContext
	for _, span := range recorder.Ended() {
		if span.Name() == "consume" {
			consumeParent = span.Parent()
			break
		}
	}
	if consumeParent.TraceID() != published.TraceID() || consumeParent.SpanID() != published.SpanID() {
		t.Fatalf("consumer parent = %s/%s, want publish span %s/%s",
			consumeParent.TraceID(), consumeParent.SpanID(), published.TraceID(), published.SpanID())
	}

	if got := newHeaderCarrier(headers).Get("event_type"); got != "trip.completed" {
		t.Fatalf("existing Kafka header = %q", got)
	}
	if got := newHeaderCarrier(headers).Get("traceparent"); got == "" {
		t.Fatal("Kafka message has no W3C traceparent header")
	}
}
