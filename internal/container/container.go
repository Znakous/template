package container

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	googlegrpc "google.golang.org/grpc"

	"github.com/Znakous/template/internal/config"
	"github.com/Znakous/template/internal/gateway/push"
	grpcx "github.com/Znakous/template/internal/grpc"
	positiongrpc "github.com/Znakous/template/internal/grpc/positions"
	creategrpc "github.com/Znakous/template/internal/grpc/trip/create"
	finishgrpc "github.com/Znakous/template/internal/grpc/trip/finish"
	getgrpc "github.com/Znakous/template/internal/grpc/trip/get"
	httpx "github.com/Znakous/template/internal/http"
	healthh "github.com/Znakous/template/internal/http/health"
	positionhttp "github.com/Znakous/template/internal/http/positions"
	createh "github.com/Znakous/template/internal/http/trip/create"
	finishh "github.com/Znakous/template/internal/http/trip/finish"
	geth "github.com/Znakous/template/internal/http/trip/get"
	"github.com/Znakous/template/internal/infra/postgres"
	"github.com/Znakous/template/internal/infra/postgres/transaction"
	"github.com/Znakous/template/internal/infra/telemetry"
	repoIdempotency "github.com/Znakous/template/internal/repository/idempotency"
	repoPosition "github.com/Znakous/template/internal/repository/position"
	repoHistory "github.com/Znakous/template/internal/repository/status_history"
	repoTrip "github.com/Znakous/template/internal/repository/trip"
	positiontelemetry "github.com/Znakous/template/internal/telemetry"
	positionu "github.com/Znakous/template/internal/usecase/position"
	createu "github.com/Znakous/template/internal/usecase/trip/create"
	finishu "github.com/Znakous/template/internal/usecase/trip/finish"
	getu "github.com/Znakous/template/internal/usecase/trip/get"
	"github.com/Znakous/template/internal/worker/positions"
)

type Container struct {
	Logger          *slog.Logger
	Handler         http.Handler
	GRPCServer      *googlegrpc.Server
	ShutdownTimeout time.Duration
	close           func()
	stopBackground  func(context.Context) error
}

func (c *Container) Close() {
	if c.close != nil {
		c.close()
	}
}

func (c *Container) StopBackground(ctx context.Context) error {
	if c.stopBackground == nil {
		return nil
	}
	return c.stopBackground(ctx)
}

func New(ctx context.Context, cfg config.Config) (*Container, error) {
	tel, shutdownTelemetry, err := telemetry.New(cfg)
	if err != nil {
		return nil, err
	}
	logger := tel.Logger
	databaseTracer, err := telemetry.NewDBQueryTracer()
	if err != nil {
		_ = shutdownTelemetry(context.Background())
		return nil, err
	}

	pool, err := postgres.NewPool(ctx, cfg, databaseTracer)
	if err != nil {
		_ = shutdownTelemetry(context.Background())
		return nil, err
	}

	transactions := transaction.New(pool, cfg.DatabaseQueryTimeout)
	tripRepo := repoTrip.New(pool)
	idempotencyRepo := repoIdempotency.New(pool)
	historyRepo := repoHistory.New(pool)
	positionRepo := repoPosition.New(pool)

	createUC := createu.New(transactions, tripRepo, historyRepo, idempotencyRepo, cfg.DatabaseQueryTimeout, tel.Business, logger)
	getUC := getu.New(tripRepo, cfg.DatabaseQueryTimeout)
	finishUC := finishu.New(transactions, tripRepo, historyRepo, cfg.DatabaseQueryTimeout, tel.Business, logger)
	positionMetrics, err := positiontelemetry.NewPositionMetrics()
	if err != nil {
		pool.Close()
		_ = shutdownTelemetry(context.Background())
		return nil, fmt.Errorf("initialize position metrics: %w", err)
	}
	positionUC := positionu.New(transactions, positionRepo, tripRepo, cfg.DatabaseQueryTimeout, positionMetrics)

	var pushClient positions.PositionRequester
	var closePushClient func()
	switch cfg.PushTransport {
	case "http":
		client, err := push.NewClient(cfg.PushHTTPURL, cfg.PushRequestTimeout)
		if err != nil {
			pool.Close()
			_ = shutdownTelemetry(context.Background())
			return nil, fmt.Errorf("initialize HTTP push client: %w", err)
		}
		pushClient = client
		closePushClient = client.Close
	case "grpc":
		client, err := push.NewGRPCClient(cfg.PushGRPCAddr, cfg.PushRequestTimeout, logger, tel.GRPCClientDuration)
		if err != nil {
			pool.Close()
			_ = shutdownTelemetry(context.Background())
			return nil, fmt.Errorf("initialize gRPC push client: %w", err)
		}
		pushClient = client
		closePushClient = func() {
			if err := client.Close(); err != nil {
				logger.Error("close gRPC push client", "error", err)
			}
		}
	default:
		pool.Close()
		_ = shutdownTelemetry(context.Background())
		return nil, fmt.Errorf("unsupported push transport %q", cfg.PushTransport)
	}
	positionPool, err := positions.New(
		positionUC,
		pushClient,
		positionMetrics,
		logger,
		nil,
		cfg.PositionCheckInterval,
		cfg.PositionStaleAfter,
		cfg.PositionWorkers,
		cfg.PositionQueueSize,
		cfg.PushRequestTimeout,
	)
	if err != nil {
		closePushClient()
		pool.Close()
		_ = shutdownTelemetry(context.Background())
		return nil, fmt.Errorf("initialize position worker pool: %w", err)
	}
	if err := positionPool.Start(ctx); err != nil {
		closePushClient()
		pool.Close()
		_ = shutdownTelemetry(context.Background())
		return nil, fmt.Errorf("start position worker pool: %w", err)
	}

	readiness := postgres.NewReadiness(pool, cfg.DatabaseQueryTimeout)

	createHandler := createh.New(createUC, logger)
	getHandler := geth.New(getUC, logger)
	finishHandler := finishh.New(finishUC, logger)
	healthHandler := healthh.New(readiness)
	positionHandler := positionhttp.New(positionUC, positionPool, logger)

	handler := httpx.NewRouter(createHandler, getHandler, finishHandler, healthHandler, positionHandler, logger, tel.TracerProvider, tel.MeterProvider, tel.HTTPActiveRequests)

	createGRPCHandler := creategrpc.New(createUC)
	getGRPCHandler := getgrpc.New(getUC)
	finishGRPCHandler := finishgrpc.New(finishUC)
	positionGRPCHandler := positiongrpc.New(positionUC, positionPool)
	grpcServer := grpcx.NewRPCServer(
		createGRPCHandler,
		getGRPCHandler,
		finishGRPCHandler,
		positionGRPCHandler,
		logger,
		tel.TracerProvider,
		tel.GRPCServerDuration,
	)

	return &Container{
		Logger:          logger,
		Handler:         handler,
		GRPCServer:      grpcServer,
		ShutdownTimeout: cfg.ShutdownTimeout,
		stopBackground:  positionPool.Stop,
		close: func() {
			closePushClient()
			pool.Close()
			_ = shutdownTelemetry(context.Background())
		},
	}, nil
}
