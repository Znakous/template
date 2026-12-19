package push

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pushv1 "github.com/Znakous/template/internal/generated/push/v1"
)

const requestPositionMethod = pushv1.PushService_SendPush_FullMethodName

type GRPCClient struct {
	conn            *grpc.ClientConn
	client          pushv1.PushServiceClient
	timeout         time.Duration
	logger          *slog.Logger
	requestDuration metric.Float64Histogram
}

func NewGRPCClient(
	address string,
	timeout time.Duration,
	logger *slog.Logger,
	requestDuration metric.Float64Histogram,
) (*GRPCClient, error) {
	if err := validateGRPCClientConfig(address, timeout, logger, requestDuration); err != nil {
		return nil, err
	}

	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("create push gRPC connection: %w", err)
	}
	return &GRPCClient{
		conn:            conn,
		client:          pushv1.NewPushServiceClient(conn),
		timeout:         timeout,
		logger:          logger,
		requestDuration: requestDuration,
	}, nil
}

func (c *GRPCClient) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	ctx, span := otel.Tracer("trip-service").Start(ctx, "push.SendPush",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.method", requestPositionMethod),
		),
	)
	defer span.End()
	ctx = outgoingTraceContext(ctx)

	started := time.Now()
	_, err := c.client.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	})
	duration := time.Since(started)
	code := status.Code(err)
	codeName := grpcCodeName(code)
	attrs := metric.WithAttributes(
		attribute.String("rpc.method", requestPositionMethod),
		attribute.String("rpc.grpc.status_code", codeName),
	)
	c.requestDuration.Record(ctx, duration.Seconds(), attrs)
	span.SetAttributes(attribute.String("rpc.grpc.status_code", codeName))

	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, codeName)
		c.logger.WarnContext(ctx, "push gRPC request failed",
			"rpc.method", requestPositionMethod,
			"rpc.grpc.status_code", codeName,
			"duration_ms", duration.Milliseconds(),
			"driver_id", driverID,
			"trip_id", tripID,
			"error", err,
		)
		return fmt.Errorf("push gRPC request failed with %s: %w", codeName, err)
	}

	c.logger.DebugContext(ctx, "push gRPC request completed",
		"rpc.method", requestPositionMethod,
		"rpc.grpc.status_code", codeName,
		"duration_ms", duration.Milliseconds(),
		"driver_id", driverID,
		"trip_id", tripID,
	)
	return nil
}

func (c *GRPCClient) Close() error {
	if err := c.conn.Close(); err != nil {
		return fmt.Errorf("close push gRPC connection: %w", err)
	}
	return nil
}

func validateGRPCClientConfig(
	address string,
	timeout time.Duration,
	logger *slog.Logger,
	requestDuration metric.Float64Histogram,
) error {
	if strings.TrimSpace(address) == "" {
		return fmt.Errorf("PUSH_GRPC_ADDR is required")
	}
	if timeout <= 0 {
		return fmt.Errorf("push request timeout must be positive")
	}
	if logger == nil {
		return fmt.Errorf("push gRPC logger is required")
	}
	if requestDuration == nil {
		return fmt.Errorf("push gRPC request duration metric is required")
	}
	return nil
}
