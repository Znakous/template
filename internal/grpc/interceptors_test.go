package grpc

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	tripv1 "github.com/Znakous/template/internal/generated/trip/v1"
)

func TestServerInterceptorsRecoverTraceAndRecordMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	requestDuration, err := meterProvider.Meter("test").Float64Histogram("rpc.server.duration")
	if err != nil {
		t.Fatal(err)
	}
	spanRecorder := tracetest.NewSpanRecorder()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder))
	t.Cleanup(func() {
		_ = tracerProvider.Shutdown(context.Background())
		_ = meterProvider.Shutdown(context.Background())
	})

	interceptor := newServerInterceptors(
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		tracerProvider,
		requestDuration,
	).unary()
	info := &grpc.UnaryServerInfo{FullMethod: "/tripgo.trip.v1.TripService/CreateTrip"}
	handler := func(context.Context, any) (any, error) {
		panic("test panic")
	}

	_, callErr := interceptor(context.Background(), nil, info, handler)
	if status.Code(callErr) != codes.Internal {
		t.Fatalf("status code = %s, want %s", status.Code(callErr), codes.Internal)
	}
	endedSpans := spanRecorder.Ended()
	if len(endedSpans) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(endedSpans))
	}
	if endedSpans[0].Status().Code != otelcodes.Error {
		t.Fatalf("span status = %s, want error", endedSpans[0].Status().Code)
	}

	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	if got := findHistogramCount(data, "rpc.server.duration"); got != 1 {
		t.Fatalf("gRPC server duration samples = %d, want 1", got)
	}
	if !histogramHasAttributes(data, "rpc.server.duration", "/tripgo.trip.v1.TripService/CreateTrip", "Internal") {
		t.Fatal("server duration histogram is missing rpc.method or rpc.grpc.status_code attributes")
	}
}

func TestRequestLogLevel(t *testing.T) {
	for _, test := range []struct {
		code codes.Code
		want slog.Level
	}{
		{code: codes.OK, want: slog.LevelInfo},
		{code: codes.InvalidArgument, want: slog.LevelWarn},
		{code: codes.NotFound, want: slog.LevelWarn},
		{code: codes.DeadlineExceeded, want: slog.LevelWarn},
		{code: codes.ResourceExhausted, want: slog.LevelWarn},
		{code: codes.Internal, want: slog.LevelError},
	} {
		if got := requestLogLevel(test.code); got != test.want {
			t.Errorf("requestLogLevel(%s) = %s, want %s", test.code, got, test.want)
		}
	}
}

func TestUnaryClientMetricsRecordsDurationAndAttributes(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	duration, err := meterProvider.Meter("test").Float64Histogram("rpc.client.duration")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = meterProvider.Shutdown(context.Background())
	})

	method := "/neighbor.v1.Neighbor/Call"
	err = UnaryClientMetrics(duration)(
		context.Background(),
		method,
		nil,
		nil,
		nil,
		func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			return status.Error(codes.Unavailable, "neighbor unavailable")
		},
	)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("call status = %s, want %s", status.Code(err), codes.Unavailable)
	}

	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	if got := findHistogramCount(data, "rpc.client.duration"); got != 1 {
		t.Fatalf("gRPC client duration samples = %d, want 1", got)
	}
	if !histogramHasAttributes(data, "rpc.client.duration", method, "Unavailable") {
		t.Fatal("client duration histogram is missing rpc.method or rpc.grpc.status_code attributes")
	}
}

func TestRPCServerRegistersHealthAndReflection(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	requestDuration, err := meterProvider.Meter("test").Float64Histogram("rpc.server.duration")
	if err != nil {
		t.Fatal(err)
	}
	tracerProvider := sdktrace.NewTracerProvider()
	t.Cleanup(func() {
		_ = tracerProvider.Shutdown(context.Background())
		_ = meterProvider.Shutdown(context.Background())
	})
	server := NewRPCServer(
		nil,
		nil,
		nil,
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		tracerProvider,
		requestDuration,
	)
	listener := bufconnListener(t)
	go func() {
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return listener.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	healthResponse, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{
		Service: tripv1.TripService_ServiceDesc.ServiceName,
	})
	if err != nil {
		t.Fatalf("gRPC health check: %v", err)
	}
	if healthResponse.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("health status = %s, want SERVING", healthResponse.GetStatus())
	}

	reflectionClient := grpc_reflection_v1.NewServerReflectionClient(conn)
	reflectionStream, err := reflectionClient.ServerReflectionInfo(ctx)
	if err != nil {
		t.Fatalf("open reflection stream: %v", err)
	}
	if err := reflectionStream.Send(&grpc_reflection_v1.ServerReflectionRequest{
		MessageRequest: &grpc_reflection_v1.ServerReflectionRequest_ListServices{ListServices: ""},
	}); err != nil {
		t.Fatalf("request reflected services: %v", err)
	}
	reflectionResponse, err := reflectionStream.Recv()
	if err != nil {
		t.Fatalf("receive reflected services: %v", err)
	}
	if !containsService(reflectionResponse.GetListServicesResponse().GetService(), "grpc.health.v1.Health") ||
		!containsService(reflectionResponse.GetListServicesResponse().GetService(), tripv1.TripService_ServiceDesc.ServiceName) {
		t.Fatalf("reflection did not list health and trip services: %v", reflectionResponse.GetListServicesResponse().GetService())
	}
}

func findHistogramCount(data metricdata.ResourceMetrics, name string) uint64 {
	for _, scope := range data.ScopeMetrics {
		for _, current := range scope.Metrics {
			if current.Name != name {
				continue
			}
			histogram, ok := current.Data.(metricdata.Histogram[float64])
			if !ok {
				return 0
			}
			for _, point := range histogram.DataPoints {
				if point.Attributes.Len() > 0 && point.Count > 0 {
					return point.Count
				}
			}
		}
	}
	return 0
}

func histogramHasAttributes(data metricdata.ResourceMetrics, name, method, code string) bool {
	for _, scope := range data.ScopeMetrics {
		for _, current := range scope.Metrics {
			if current.Name != name {
				continue
			}
			histogram, ok := current.Data.(metricdata.Histogram[float64])
			if !ok {
				return false
			}
			for _, point := range histogram.DataPoints {
				methodAttr, methodOK := point.Attributes.Value(attribute.Key("rpc.method"))
				codeAttr, codeOK := point.Attributes.Value(attribute.Key("rpc.grpc.status_code"))
				if methodOK && codeOK && methodAttr.AsString() == method && codeAttr.AsString() == code {
					return true
				}
			}
		}
	}
	return false
}

func containsService(services []*grpc_reflection_v1.ServiceResponse, name string) bool {
	for _, service := range services {
		if service.GetName() == name {
			return true
		}
	}
	return false
}

func bufconnListener(t *testing.T) *bufconn.Listener {
	t.Helper()
	return bufconn.Listen(1 << 20)
}
