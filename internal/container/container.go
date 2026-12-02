package container

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/Znakous/template/internal/config"
	httpx "github.com/Znakous/template/internal/http"
	healthh "github.com/Znakous/template/internal/http/health"
	createh "github.com/Znakous/template/internal/http/trip/create"
	finishh "github.com/Znakous/template/internal/http/trip/finish"
	geth "github.com/Znakous/template/internal/http/trip/get"
	"github.com/Znakous/template/internal/infra/postgres"
	"github.com/Znakous/template/internal/infra/postgres/transaction"
	"github.com/Znakous/template/internal/infra/telemetry"
	repoIdempotency "github.com/Znakous/template/internal/repository/idempotency"
	repoHistory "github.com/Znakous/template/internal/repository/status_history"
	repoTrip "github.com/Znakous/template/internal/repository/trip"
	createu "github.com/Znakous/template/internal/usecase/trip/create"
	finishu "github.com/Znakous/template/internal/usecase/trip/finish"
	getu "github.com/Znakous/template/internal/usecase/trip/get"
)

type Container struct {
	Logger          *slog.Logger
	Handler         http.Handler
	ShutdownTimeout time.Duration
	close           func()
}

func (c *Container) Close() {
	if c.close != nil {
		c.close()
	}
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

	createUC := createu.New(transactions, tripRepo, historyRepo, idempotencyRepo, cfg.DatabaseQueryTimeout, tel.Business, logger)
	getUC := getu.New(tripRepo, cfg.DatabaseQueryTimeout)
	finishUC := finishu.New(transactions, tripRepo, historyRepo, cfg.DatabaseQueryTimeout, tel.Business, logger)

	readiness := postgres.NewReadiness(pool, cfg.DatabaseQueryTimeout)

	createHandler := createh.New(createUC, logger)
	getHandler := geth.New(getUC, logger)
	finishHandler := finishh.New(finishUC, logger)
	healthHandler := healthh.New(readiness)

	handler := httpx.NewRouter(createHandler, getHandler, finishHandler, healthHandler, logger, tel.TracerProvider, tel.MeterProvider, tel.HTTPActiveRequests)

	return &Container{
		Logger:          logger,
		Handler:         handler,
		ShutdownTimeout: cfg.ShutdownTimeout,
		close: func() {
			pool.Close()
			_ = shutdownTelemetry(context.Background())
		},
	}, nil
}
