package telemetry

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
)

type dbQueryMeasurement struct {
	startedAt  time.Time
	operation  string
	collection string
}

type dbQueryMeasurementKey struct{}

type dbQueryTracer struct {
	tracer   *otelpgx.Tracer
	duration metric.Float64Histogram
}

func NewDBQueryTracer() (pgx.QueryTracer, error) {
	return newDBQueryTracer(otel.Meter(meterName), otel.GetTracerProvider())
}

func newDBQueryTracer(meter metric.Meter, tracerProvider trace.TracerProvider) (pgx.QueryTracer, error) {
	duration, err := meter.Float64Histogram(
		"db.client.operation.duration",
		metric.WithDescription("Duration of database client operations."),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10),
	)
	if err != nil {
		return nil, fmt.Errorf("create database operation duration histogram: %w", err)
	}
	return &dbQueryTracer{
		tracer: otelpgx.NewTracer(
			otelpgx.WithMeterProvider(metricnoop.NewMeterProvider()),
			otelpgx.WithTracerProvider(tracerProvider),
		),
		duration: duration,
	}, nil
}

func (t *dbQueryTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	ctx = t.tracer.TraceQueryStart(ctx, conn, data)
	measurement := dbQueryMeasurement{
		startedAt:  time.Now(),
		operation:  otelpgx.SQLOperationName(ctx, data.SQL),
		collection: sqlCollectionName(data.SQL),
	}
	if measurement.collection != "" {
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("db.collection.name", measurement.collection))
	}
	return context.WithValue(ctx, dbQueryMeasurementKey{}, measurement)
}

func (t *dbQueryTracer) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	if measurement, ok := ctx.Value(dbQueryMeasurementKey{}).(dbQueryMeasurement); ok {
		attrs := make([]attribute.KeyValue, 0, 3)
		if measurement.operation != "" {
			attrs = append(attrs, attribute.String("db.operation.name", measurement.operation))
		}
		if measurement.collection != "" {
			attrs = append(attrs, attribute.String("db.collection.name", measurement.collection))
		}
		if data.Err != nil {
			errType := databaseErrorType(data.Err)
			attrs = append(attrs, attribute.String("error.type", errType))
			trace.SpanFromContext(ctx).SetAttributes(attribute.String("error.type", errType))
		}
		t.duration.Record(ctx, time.Since(measurement.startedAt).Seconds(), metric.WithAttributes(attrs...))
	}
	t.tracer.TraceQueryEnd(ctx, conn, data)
}

func databaseErrorType(err error) string {
	var postgresError *pgconn.PgError
	if errors.As(err, &postgresError) {
		return postgresError.Code
	}
	return fmt.Sprintf("%T", err)
}

func sqlCollectionName(statement string) string {
	fields := strings.Fields(statement)
	for index, field := range fields {
		keyword := strings.ToUpper(strings.Trim(field, "(),;"))
		if keyword != "FROM" && keyword != "INTO" && keyword != "UPDATE" && keyword != "JOIN" {
			continue
		}
		if index+1 >= len(fields) {
			return ""
		}
		table := strings.Trim(fields[index+1], "\"'`;,()")
		if schemaSeparator := strings.LastIndexByte(table, '.'); schemaSeparator >= 0 {
			table = table[schemaSeparator+1:]
		}
		return strings.Trim(table, "\"'`")
	}
	return ""
}
