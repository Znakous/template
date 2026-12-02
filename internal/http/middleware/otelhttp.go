package middleware

import (
	"context"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.34.0"
)

func OTelHTTP(router chi.Router, tp *sdktrace.TracerProvider, mp *sdkmetric.MeterProvider, activeRequests metric.Int64UpDownCounter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		handler := otelhttp.NewHandler(next, "",
			otelhttp.WithTracerProvider(tp),
			otelhttp.WithMeterProvider(mp),
			otelhttp.WithSpanNameFormatter(spanNameFormatter),
		)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			route, matched := matchRoutePattern(router, r)
			ctx := r.Context()
			attrs := []attribute.KeyValue{attribute.String("http.request.method", r.Method)}
			if matched {
				ctx = context.WithValue(ctx, semconv.HTTPRouteKey, route)
				labeler, _ := otelhttp.LabelerFromContext(ctx)
				labeler.Add(semconv.HTTPRoute(route))
				ctx = otelhttp.ContextWithLabeler(ctx, labeler)
				attrs = append(attrs, semconv.HTTPRoute(route))
			}

			activeRequests.Add(ctx, 1, metric.WithAttributes(attrs...))
			defer activeRequests.Add(ctx, -1, metric.WithAttributes(attrs...))

			handler.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func spanNameFormatter(_ string, r *http.Request) string {
	method := strings.ToUpper(r.Method)
	route, _ := r.Context().Value(semconv.HTTPRouteKey).(string)
	if route == "" {
		route = "<unmatched>"
	}
	return method + " " + route
}

func matchRoutePattern(router chi.Router, r *http.Request) (string, bool) {
	routeContext := chi.NewRouteContext()
	path := r.URL.RawPath
	if path == "" {
		path = r.URL.Path
	}
	if path == "" {
		path = "/"
	}
	if !router.Match(routeContext, r.Method, path) {
		return "", false
	}
	return routeContext.RoutePattern(), true
}
