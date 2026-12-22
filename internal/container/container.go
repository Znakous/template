package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	googlegrpc "google.golang.org/grpc"

	"github.com/Znakous/template/internal/config"
	"github.com/Znakous/template/internal/events/tripcommand"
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
	tripcache "github.com/Znakous/template/internal/infra/cache"
	"github.com/Znakous/template/internal/infra/circuitbreaker"
	"github.com/Znakous/template/internal/infra/kafka"
	"github.com/Znakous/template/internal/infra/postgres"
	"github.com/Znakous/template/internal/infra/postgres/transaction"
	"github.com/Znakous/template/internal/infra/ratelimiter"
	"github.com/Znakous/template/internal/infra/telemetry"
	"github.com/Znakous/template/internal/positionstream"
	repoIdempotency "github.com/Znakous/template/internal/repository/idempotency"
	repoOutbox "github.com/Znakous/template/internal/repository/outbox"
	repoPosition "github.com/Znakous/template/internal/repository/position"
	repoProcessedCommand "github.com/Znakous/template/internal/repository/processedcommand"
	repoHistory "github.com/Znakous/template/internal/repository/status_history"
	repoTrip "github.com/Znakous/template/internal/repository/trip"
	"github.com/Znakous/template/internal/retry"
	positiontelemetry "github.com/Znakous/template/internal/telemetry"
	positionu "github.com/Znakous/template/internal/usecase/position"
	createu "github.com/Znakous/template/internal/usecase/trip/create"
	finishu "github.com/Znakous/template/internal/usecase/trip/finish"
	getu "github.com/Znakous/template/internal/usecase/trip/get"
	outboxworker "github.com/Znakous/template/internal/worker/outbox"
	"github.com/Znakous/template/internal/worker/positions"
	"github.com/Znakous/template/internal/ws"
)

type Container struct {
	Logger          *slog.Logger
	Handler         http.Handler
	GRPCServer      *googlegrpc.Server
	ShutdownTimeout time.Duration
	close           func()
	stopBackground  func(context.Context) error
	stopStreams     func(context.Context) error
	backgroundDone  <-chan struct{}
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

func (c *Container) StopStreams(ctx context.Context) error {
	if c.stopStreams != nil {
		return c.stopStreams(ctx)
	}
	return nil
}

func (c *Container) BackgroundDone() <-chan struct{} {
	return c.backgroundDone
}

func New(ctx context.Context, cfg config.Config) (*Container, error) {
	tel, shutdownTelemetry, err := telemetry.New(cfg)
	if err != nil {
		return nil, err
	}
	logger := tel.Logger
	var (
		initialized bool
		closeOnce   sync.Once
		closers     []func()
	)
	cleanup := func() {
		closeOnce.Do(func() {
			for i := len(closers) - 1; i >= 0; i-- {
				closers[i]()
			}
		})
	}
	defer func() {
		if !initialized {
			cleanup()
		}
	}()
	closers = append(closers, func() {
		_ = shutdownTelemetry(context.Background())
	})

	driverUpdates, err := ws.New(ws.Config{
		WriteTimeout:     cfg.WSWriteTimeout,
		PingInterval:     cfg.WSPingInterval,
		ClientBufferSize: cfg.WSClientBufferSize,
	}, logger)
	if err != nil {
		return nil, fmt.Errorf("initialize WebSocket driver updates: %w", err)
	}

	databaseTracer, err := telemetry.NewDBQueryTracer()
	if err != nil {
		return nil, err
	}

	retryer, err := retry.New(retry.Config{
		MaxAttempts: cfg.PushRetryMaxAttempts,
		Initial:     cfg.PushBackoffInitial,
		Max:         cfg.PushBackoffMax,
		Multiplier:  cfg.PushBackoffMultiplier,
		Jitter:      cfg.PushBackoffJitter,
	})
	if err != nil {
		return nil, fmt.Errorf("initialize retry policy: %w", err)
	}

	pool, err := postgres.NewPool(ctx, cfg, databaseTracer)
	if err != nil {
		return nil, err
	}
	closers = append(closers, pool.Close)

	transactions := transaction.New(pool, cfg.DatabaseQueryTimeout)
	tripRepo := repoTrip.New(pool)
	tripCache, err := tripcache.New(tripRepo, tripcache.Config{
		TTL:        cfg.CacheTTL,
		MaxEntries: cfg.CacheMaxEntries,
		Shards:     cfg.CacheShards,
	})
	if err != nil {
		return nil, fmt.Errorf("initialize trip cache: %w", err)
	}
	if err := tripCache.Start(ctx); err != nil {
		return nil, fmt.Errorf("start trip cache cleaner: %w", err)
	}
	closers = append(closers, tripCache.Close)
	idempotencyRepo := repoIdempotency.New(pool)
	historyRepo := repoHistory.New(pool)
	positionRepo := repoPosition.New(pool)
	positionStreams := positionstream.New()
	closers = append(closers, positionStreams.Close)
	getUC := getu.New(tripCache, cfg.DatabaseQueryTimeout)
	kafkaMetrics, err := positiontelemetry.NewKafkaMetrics()
	if err != nil {
		return nil, fmt.Errorf("initialize Kafka metrics: %w", err)
	}
	kafkaProducer, err := kafka.NewProducer(cfg.BrokerBrokers, cfg.BrokerRequestTimeout, kafkaMetrics)
	if err != nil {
		return nil, fmt.Errorf("initialize Kafka producer: %w", err)
	}
	closers = append(closers, func() {
		kafkaProducer.Close()
	})
	retryingKafkaPublisher, err := kafka.NewRetryingPublisher(
		kafkaProducer, retryer, cfg.BrokerRequestTimeout,
	)
	if err != nil {
		return nil, fmt.Errorf("initialize Kafka retry publisher: %w", err)
	}
	outboxRepository, err := repoOutbox.New(
		pool,
		cfg.DatabaseQueryTimeout,
		outboxProcessingTimeout(cfg.DatabaseQueryTimeout, retryer.MaxElapsed(cfg.BrokerRequestTimeout)),
	)
	if err != nil {
		return nil, fmt.Errorf("initialize outbox repository: %w", err)
	}
	outboxMetrics, err := positiontelemetry.NewOutboxMetrics()
	if err != nil {
		return nil, fmt.Errorf("initialize outbox metrics: %w", err)
	}
	outboxPublisher, err := outboxworker.New(
		outboxRepository,
		retryingKafkaPublisher,
		retryer,
		outboxMetrics,
		kafkaMetrics,
		logger,
		outboxworker.Config{
			Topic:     cfg.TripEventsTopic,
			PollEvery: cfg.OutboxPollInterval,
			BatchSize: cfg.OutboxBatchSize,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("initialize outbox publisher: %w", err)
	}
	finishUC := finishu.New(
		transactions, tripRepo, historyRepo, cfg.DatabaseQueryTimeout, tel.Business, logger,
		outboxRepository, positionStreams,
	)
	finishUC.SetTripCacheInvalidator(tripCache)
	finishUC.SetTripEventNotifier(driverUpdates)
	positionMetrics, err := positiontelemetry.NewPositionMetrics()
	if err != nil {
		return nil, fmt.Errorf("initialize position metrics: %w", err)
	}
	positionUC := positionu.New(transactions, positionRepo, tripRepo, cfg.DatabaseQueryTimeout, positionMetrics, positionStreams)
	positionUC.SetTripCacheInvalidator(tripCache)

	positionPool, closePushClient, err := newPositionWorkerPool(
		cfg, logger, tel, retryer, positionUC, positionMetrics,
	)
	closers = append(closers, closePushClient)
	if err != nil {
		return nil, err
	}
	createUC := createu.New(
		transactions, tripRepo, historyRepo, idempotencyRepo, cfg.DatabaseQueryTimeout, tel.Business, logger,
		repoProcessedCommand.New(pool),
	)
	createUC.SetTripCacheInvalidator(tripCache)
	createUC.SetTripEventNotifier(driverUpdates)
	commandConsumer, err := kafka.NewConsumer(
		cfg.BrokerBrokers, cfg.TripCommandsTopic, cfg.ConsumerGroup, cfg.CommandConsumerWorkers,
		cfg.BrokerRequestTimeout, logger,
	)
	if err != nil {
		return nil, fmt.Errorf("initialize Kafka command consumer: %w", err)
	}
	closers = append(closers, func() {
		if err := commandConsumer.Close(); err != nil {
			logger.Error("close Kafka consumer", "error", err)
		}
	})
	if err := startBackgroundServices(ctx, positionPool, outboxPublisher); err != nil {
		return nil, err
	}
	closers = append(closers, func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := outboxPublisher.Stop(closeCtx); err != nil {
			logger.Error("close outbox publisher", "error", err)
		}
	})
	commandHandler := tripcommand.NewConsumer(createUC, kafkaMetrics)
	deadLetterPublisher := tripcommand.NewDeadLetterPublisher(retryingKafkaPublisher, cfg.TripCommandsDLQTopic, logger, kafkaMetrics)
	consumerCtx, cancelConsumer := context.WithCancel(ctx)
	consumerDone := make(chan struct{})
	var consumerErr error
	go func() {
		consumerErr = commandConsumer.Run(consumerCtx, commandHandler.Handle, deadLetterPublisher.Publish)
		if consumerErr != nil {
			logger.Error("Kafka command consumer stopped", "error", consumerErr)
		} else if consumerCtx.Err() == nil {
			consumerErr = errors.New("kafka command consumer stopped unexpectedly")
			logger.Error("Kafka command consumer stopped", "error", consumerErr)
		}
		close(consumerDone)
	}()
	closers = append(closers, cancelConsumer)

	readiness := postgres.NewReadiness(pool, cfg.DatabaseQueryTimeout)

	createHandler := createh.New(createUC, logger)
	getHandler := geth.New(getUC, logger)
	finishHandler := finishh.New(finishUC, logger)
	healthHandler := healthh.New(readiness)
	positionHandler := positionhttp.New(positionUC, positionPool, logger)

	handler := httpx.NewRouter(
		createHandler, getHandler, finishHandler, healthHandler, positionHandler,
		logger, tel.TracerProvider, tel.MeterProvider, tel.HTTPActiveRequests, driverUpdates,
	)

	createGRPCHandler := creategrpc.New(createUC)
	getGRPCHandler := getgrpc.New(getUC)
	finishGRPCHandler := finishgrpc.New(finishUC)
	positionGRPCHandler := positiongrpc.New(positionUC, positionPool, positionStreams, getUC)
	grpcServer := grpcx.NewRPCServer(
		createGRPCHandler,
		getGRPCHandler,
		finishGRPCHandler,
		positionGRPCHandler,
		logger,
		tel.TracerProvider,
		tel.GRPCServerDuration,
	)

	container := &Container{
		Logger:          logger,
		Handler:         handler,
		GRPCServer:      grpcServer,
		ShutdownTimeout: cfg.ShutdownTimeout,
		backgroundDone:  consumerDone,
		close: func() {
			cleanup()
		},
		stopBackground: func(stopCtx context.Context) error {
			positionStreams.Close()
			cancelConsumer()
			var stopErr error
			select {
			case <-consumerDone:
			case <-stopCtx.Done():
				stopErr = stopCtx.Err()
				commandConsumer.ForceStop()
				<-consumerDone
			}
			if stopErr == nil {
				stopErr = consumerErr
			}
			positionErr := positionPool.Stop(stopCtx)
			outboxErr := outboxPublisher.Stop(stopCtx)
			if stopErr != nil || positionErr != nil || outboxErr != nil {
				return fmt.Errorf("stop background services: %w", errors.Join(stopErr, positionErr, outboxErr))
			}
			return nil
		},
		stopStreams: func(stopCtx context.Context) error {
			positionStreams.Close()
			return driverUpdates.Shutdown(stopCtx)
		},
	}
	initialized = true
	return container, nil
}

func newPositionWorkerPool(
	cfg config.Config,
	logger *slog.Logger,
	tel *telemetry.Telemetry,
	retryer *retry.Retryer,
	positionUC *positionu.Usecase,
	positionMetrics *positiontelemetry.PositionMetrics,
) (*positions.Pool, func(), error) {
	pushClient, closePushClient, err := newPushClient(cfg, logger, tel)
	if closePushClient == nil {
		closePushClient = func() {}
	}
	if err != nil {
		return nil, closePushClient, err
	}
	rateLimiter, err := ratelimiter.New(cfg.PushRateLimitRPS, cfg.PushRateLimitBurst)
	if err != nil {
		return nil, closePushClient, fmt.Errorf("initialize Push Service rate limiter: %w", err)
	}
	limitedPushClient, err := positions.NewLimitedRequester(pushClient, rateLimiter)
	if err != nil {
		return nil, closePushClient, fmt.Errorf("initialize Push Service rate limiter: %w", err)
	}
	retryingPushClient, err := push.NewRetryingRequester(limitedPushClient, retryer)
	if err != nil {
		return nil, closePushClient, fmt.Errorf("initialize Push Service retry client: %w", err)
	}
	pushBreaker, err := circuitbreaker.New(circuitbreaker.Config{
		FailureThreshold: cfg.PushCircuitBreaker.FailureThreshold,
		OpenTimeout:      cfg.PushCircuitBreaker.OpenTimeout,
		SuccessThreshold: cfg.PushCircuitBreaker.SuccessThreshold,
	})
	if err != nil {
		return nil, closePushClient, fmt.Errorf("initialize Push Service circuit breaker: %w", err)
	}
	circuitBreakingPushClient, err := push.NewCircuitBreakingRequester(retryingPushClient, pushBreaker)
	if err != nil {
		return nil, closePushClient, fmt.Errorf("initialize Push Service circuit breaker: %w", err)
	}
	positionPool, err := positions.New(
		positionUC,
		circuitBreakingPushClient,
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
		return nil, closePushClient, fmt.Errorf("initialize position worker pool: %w", err)
	}
	return positionPool, closePushClient, nil
}

func startBackgroundServices(
	ctx context.Context,
	positionPool *positions.Pool,
	outboxPublisher *outboxworker.Worker,
) error {
	if err := positionPool.Start(ctx); err != nil {
		return fmt.Errorf("start position worker pool: %w", err)
	}
	if err := outboxPublisher.Start(ctx); err != nil {
		return fmt.Errorf("start outbox publisher: %w", err)
	}
	return nil
}

func newPushClient(
	cfg config.Config,
	logger *slog.Logger,
	tel *telemetry.Telemetry,
) (positions.PositionRequester, func(), error) {
	switch cfg.PushTransport {
	case "http":
		client, err := push.NewClient(cfg.PushHTTPURL, cfg.PushRequestTimeout)
		if err != nil {
			return nil, nil, fmt.Errorf("initialize HTTP push client: %w", err)
		}
		return client, client.Close, nil
	case "grpc":
		client, err := push.NewGRPCClient(cfg.PushGRPCAddr, cfg.PushRequestTimeout, logger, tel.GRPCClientDuration)
		if err != nil {
			return nil, nil, fmt.Errorf("initialize gRPC push client: %w", err)
		}
		return client, func() {
			if err := client.Close(); err != nil {
				logger.Error("close gRPC push client", "error", err)
			}
		}, nil
	default:
		return nil, nil, fmt.Errorf("unsupported push transport %q", cfg.PushTransport)
	}
}

func outboxProcessingTimeout(queryTimeout, publishBudget time.Duration) time.Duration {
	const maxDuration = time.Duration(1<<63 - 1)
	if publishBudget > maxDuration-queryTimeout {
		return maxDuration
	}
	return queryTimeout + publishBudget
}
