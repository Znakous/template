package middleware

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestOTelHTTPRecordsActiveRequestsForMatchedRoute(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = meterProvider.Shutdown(context.Background()) })
	activeRequests, err := meterProvider.Meter("test").Int64UpDownCounter("http.server.active_requests")
	if err != nil {
		t.Fatal(err)
	}
	traceRecorder := tracetest.NewSpanRecorder()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(traceRecorder))
	t.Cleanup(func() { _ = tracerProvider.Shutdown(context.Background()) })

	entered := make(chan struct{})
	release := make(chan struct{})
	router := chi.NewRouter()
	router.Use(OTelHTTP(router, tracerProvider, meterProvider, activeRequests))
	router.Get("/trips/{tripID}", func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		w.WriteHeader(http.StatusNoContent)
	})

	requestDone := make(chan struct{})
	go func() {
		router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/trips/secret-id", nil))
		close(requestDone)
	}()
	<-entered

	active, attrs := collectActiveRequests(t, reader)
	if active != 1 {
		t.Fatalf("active requests = %d, want 1", active)
	}
	if got := stringAttributeValue(attrs, "http.request.method"); got != http.MethodGet {
		t.Errorf("http.request.method = %q, want %q", got, http.MethodGet)
	}
	if got := stringAttributeValue(attrs, "http.route"); got != "/trips/{tripID}" {
		t.Errorf("http.route = %q, want %q", got, "/trips/{tripID}")
	}

	close(release)
	<-requestDone
	active, _ = collectActiveRequests(t, reader)
	if active != 0 {
		t.Errorf("active requests after response = %d, want 0", active)
	}
}

func TestOTelHTTPDoesNotUseUnmatchedPathAsRoute(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = meterProvider.Shutdown(context.Background()) })
	activeRequests, err := meterProvider.Meter("test").Int64UpDownCounter("http.server.active_requests")
	if err != nil {
		t.Fatal(err)
	}
	traceRecorder := tracetest.NewSpanRecorder()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(traceRecorder))
	t.Cleanup(func() { _ = tracerProvider.Shutdown(context.Background()) })

	router := chi.NewRouter()
	router.Use(OTelHTTP(router, tracerProvider, meterProvider, activeRequests))
	router.Get("/trips/{tripID}", func(http.ResponseWriter, *http.Request) {})
	router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/private/secret-id", nil))

	_, attrs := collectActiveRequests(t, reader)
	if _, ok := attrs.Value(attribute.Key("http.route")); ok {
		t.Errorf("unmatched path was recorded as route %q", stringAttributeValue(attrs, "http.route"))
	}

	var spanName string
	for _, span := range traceRecorder.Ended() {
		spanName = span.Name()
		break
	}
	if spanName != "GET <unmatched>" {
		t.Errorf("unmatched request span name = %q, want %q", spanName, "GET <unmatched>")
	}
}

func collectActiveRequests(t *testing.T, reader *sdkmetric.ManualReader) (int64, attribute.Set) {
	t.Helper()
	var collected metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &collected); err != nil {
		t.Fatal(err)
	}
	for _, scope := range collected.ScopeMetrics {
		for _, current := range scope.Metrics {
			if current.Name != "http.server.active_requests" {
				continue
			}
			sum, ok := current.Data.(metricdata.Sum[int64])
			if !ok || len(sum.DataPoints) != 1 {
				t.Fatalf("active requests metric = %#v, want one sum datapoint", current.Data)
			}
			return sum.DataPoints[0].Value, sum.DataPoints[0].Attributes
		}
	}
	t.Fatal("http.server.active_requests metric was not collected")
	return 0, attribute.Set{}
}

func stringAttributeValue(attrs attribute.Set, key string) string {
	value, ok := attrs.Value(attribute.Key(key))
	if !ok {
		return ""
	}
	return value.AsString()
}
