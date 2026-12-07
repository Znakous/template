package grpc

import (
	"context"
	"log/slog"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type serverInterceptors struct {
	logger          *slog.Logger
	tracer          trace.Tracer
	requestDuration metric.Float64Histogram
}

func newServerInterceptors(
	logger *slog.Logger,
	tracerProvider trace.TracerProvider,
	requestDuration metric.Float64Histogram,
) *serverInterceptors {
	return &serverInterceptors{
		logger:          logger,
		tracer:          tracerProvider.Tracer("github.com/Znakous/template/internal/grpc"),
		requestDuration: requestDuration,
	}
}

func (i *serverInterceptors) unary() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (response any, err error) {
		ctx, span := i.startSpan(ctx, info.FullMethod)
		started := time.Now()
		defer func() {
			i.finish(ctx, span, info.FullMethod, started, err)
		}()
		defer i.recover(ctx, info.FullMethod, &response, &err)
		return handler(ctx, req)
	}
}

func (i *serverInterceptors) stream() grpc.StreamServerInterceptor {
	return func(
		server any,
		rpcStream grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) (err error) {
		ctx, span := i.startSpan(rpcStream.Context(), info.FullMethod)
		started := time.Now()
		defer func() {
			i.finish(ctx, span, info.FullMethod, started, err)
		}()
		defer i.recover(ctx, info.FullMethod, nil, &err)
		return handler(server, serverStreamWithContext{ServerStream: rpcStream, ctx: ctx})
	}
}

func (i *serverInterceptors) startSpan(ctx context.Context, method string) (context.Context, trace.Span) {
	if incoming, ok := metadata.FromIncomingContext(ctx); ok {
		ctx = otel.GetTextMapPropagator().Extract(ctx, metadataCarrier(incoming))
	}
	return i.tracer.Start(ctx, method,
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.method", method),
		),
	)
}

func (i *serverInterceptors) recover(ctx context.Context, method string, response *any, err *error) {
	if recovered := recover(); recovered != nil {
		i.logger.ErrorContext(ctx, "gRPC panic recovered",
			"method", method,
			"error", recovered,
			"stack", string(debug.Stack()),
		)
		if response != nil {
			*response = nil
		}
		*err = status.Error(codes.Internal, "Internal server error")
	}
}

func (i *serverInterceptors) finish(ctx context.Context, span trace.Span, method string, started time.Time, err error) {
	code := status.Code(err)
	recordDuration(i.requestDuration, ctx, method, started, err)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, code.String())
	}
	span.End()

	level := requestLogLevel(code)
	i.logger.Log(ctx, level, "gRPC request handled",
		"method", method,
		"status", code.String(),
		"duration_ms", time.Since(started).Milliseconds(),
	)
}

func requestLogLevel(code codes.Code) slog.Level {
	switch code {
	case codes.OK:
		return slog.LevelInfo
	case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.FailedPrecondition,
		codes.Canceled, codes.DeadlineExceeded, codes.ResourceExhausted,
		codes.Unauthenticated, codes.PermissionDenied, codes.OutOfRange, codes.Aborted:
		return slog.LevelWarn
	default:
		return slog.LevelError
	}
}

func UnaryClientMetrics(duration metric.Float64Histogram) grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context,
		method string,
		req, reply any,
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		started := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)
		recordDuration(duration, ctx, method, started, err)
		return err
	}
}

func recordDuration(duration metric.Float64Histogram, ctx context.Context, method string, started time.Time, err error) {
	duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(
		attribute.String("rpc.method", method),
		attribute.String("rpc.grpc.status_code", status.Code(err).String()),
	))
}

type serverStreamWithContext struct {
	grpc.ServerStream
	ctx context.Context
}

func (s serverStreamWithContext) Context() context.Context {
	return s.ctx
}

type metadataCarrier metadata.MD

func (c metadataCarrier) Get(key string) string {
	values := metadata.MD(c).Get(key)
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func (c metadataCarrier) Set(key, value string) {
	metadata.MD(c).Set(key, value)
}

func (c metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for key := range c {
		keys = append(keys, key)
	}
	return keys
}
