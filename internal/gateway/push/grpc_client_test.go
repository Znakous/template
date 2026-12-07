package push

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pushv1 "github.com/Znakous/template/internal/generated/push/v1"
)

type pushServiceStub struct {
	pushv1.UnimplementedPushServiceServer

	err      error
	delay    time.Duration
	requests atomic.Int64
	last     atomic.Pointer[pushv1.SendPushRequest]
}

func (s *pushServiceStub) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	s.requests.Add(1)
	s.last.Store(req)
	if s.delay > 0 {
		timer := time.NewTimer(s.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if s.err != nil {
		return nil, s.err
	}
	return &pushv1.SendPushResponse{MessageId: "accepted"}, nil
}

func startPushService(t *testing.T, service pushv1.PushServiceServer) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pushv1.RegisterPushServiceServer(server, service)
	go func() {
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})
	return listener.Addr().String()
}

func newTestGRPCClient(t *testing.T, address string, timeout time.Duration, logOutput *bytes.Buffer) (*GRPCClient, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	duration, err := meterProvider.Meter("test").Float64Histogram("rpc.client.duration")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = meterProvider.Shutdown(context.Background())
	})

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if logOutput != nil {
		logger = slog.New(slog.NewTextHandler(logOutput, nil))
	}
	client, err := NewGRPCClient(address, timeout, logger, duration)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("close client: %v", err)
		}
	})
	return client, reader
}

func TestGRPCClientSendsPushRequestAndReusesConnection(t *testing.T) {
	service := &pushServiceStub{}
	client, _ := newTestGRPCClient(t, startPushService(t, service), time.Second, nil)
	connection := client.conn
	driverID, tripID := uuid.New(), uuid.New()

	for range 2 {
		if err := client.RequestPosition(context.Background(), driverID, tripID); err != nil {
			t.Fatal(err)
		}
	}
	if client.conn != connection {
		t.Fatal("gRPC connection changed between calls")
	}
	if got := service.requests.Load(); got != 2 {
		t.Fatalf("SendPush calls = %d, want 2", got)
	}
	req := service.last.Load()
	if req == nil || req.GetRequestId() == "" || req.GetRecipientId() != driverID.String() ||
		req.GetKind() != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION || req.GetData()["trip_id"] != tripID.String() {
		t.Fatalf("SendPush request = %+v", req)
	}
}

func TestGRPCClientLogsAndMeasuresStatusCodes(t *testing.T) {
	tests := []struct {
		code     codes.Code
		logLabel string
	}{
		{code: codes.Unavailable, logLabel: "UNAVAILABLE"},
		{code: codes.DeadlineExceeded, logLabel: "DEADLINE_EXCEEDED"},
		{code: codes.ResourceExhausted, logLabel: "RESOURCE_EXHAUSTED"},
	}
	for _, tt := range tests {
		t.Run(tt.logLabel, func(t *testing.T) {
			logOutput := &bytes.Buffer{}
			service := &pushServiceStub{err: status.Error(tt.code, "push service error")}
			client, reader := newTestGRPCClient(t, startPushService(t, service), time.Second, logOutput)

			err := client.RequestPosition(context.Background(), uuid.New(), uuid.New())
			if status.Code(err) != tt.code {
				t.Fatalf("status code = %s, want %s: %v", status.Code(err), tt.code, err)
			}
			if !strings.Contains(logOutput.String(), tt.logLabel) {
				t.Fatalf("log does not contain status %s: %s", tt.logLabel, logOutput.String())
			}

			var data metricdata.ResourceMetrics
			if err := reader.Collect(context.Background(), &data); err != nil {
				t.Fatal(err)
			}
			if !durationHasStatus(data, tt.logLabel) {
				t.Fatalf("rpc.client.duration missing status %s", tt.logLabel)
			}
		})
	}
}

func TestGRPCClientAppliesRequestTimeout(t *testing.T) {
	service := &pushServiceStub{delay: time.Second}
	client, reader := newTestGRPCClient(t, startPushService(t, service), 20*time.Millisecond, nil)

	err := client.RequestPosition(context.Background(), uuid.New(), uuid.New())
	if !errors.Is(err, context.DeadlineExceeded) && status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("error = %v, want deadline exceeded", err)
	}

	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	if !durationHasStatus(data, "DEADLINE_EXCEEDED") {
		t.Fatal("rpc.client.duration missing DEADLINE_EXCEEDED")
	}
}

func TestNewGRPCClientValidatesConfiguration(t *testing.T) {
	meterProvider := sdkmetric.NewMeterProvider()
	t.Cleanup(func() {
		_ = meterProvider.Shutdown(context.Background())
	})
	duration, err := meterProvider.Meter("test").Float64Histogram("rpc.client.duration")
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.Default()
	if _, err := NewGRPCClient("", time.Second, logger, duration); err == nil {
		t.Fatal("expected empty address to fail")
	}
	if _, err := NewGRPCClient("localhost:9095", 0, logger, duration); err == nil {
		t.Fatal("expected non-positive timeout to fail")
	}
	if _, err := NewGRPCClient("localhost:9095", time.Second, nil, duration); err == nil {
		t.Fatal("expected nil logger to fail")
	}
	if _, err := NewGRPCClient("localhost:9095", time.Second, logger, nil); err == nil {
		t.Fatal("expected nil duration metric to fail")
	}
}

func durationHasStatus(data metricdata.ResourceMetrics, code string) bool {
	for _, scope := range data.ScopeMetrics {
		for _, current := range scope.Metrics {
			if current.Name != "rpc.client.duration" {
				continue
			}
			histogram, ok := current.Data.(metricdata.Histogram[float64])
			if !ok {
				return false
			}
			for _, point := range histogram.DataPoints {
				statusAttr, ok := point.Attributes.Value(attribute.Key("rpc.grpc.status_code"))
				if ok && statusAttr.AsString() == code && point.Count == 1 {
					return true
				}
			}
		}
	}
	return false
}
