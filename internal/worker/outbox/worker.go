package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel"

	"github.com/Znakous/template/internal/infra/kafka"
	"github.com/Znakous/template/internal/repository/outbox"
	"github.com/Znakous/template/internal/retry"
)

type Config struct {
	Topic     string
	PollEvery time.Duration
	BatchSize int
}

type Worker struct {
	store        Store
	publisher    Publisher
	retryer      *retry.Retryer
	metrics      Metrics
	eventMetrics EventMetrics
	logger       *slog.Logger
	config       Config

	mu      sync.Mutex
	started bool
	cancel  context.CancelFunc
	done    chan struct{}
}

func New(
	store Store,
	publisher Publisher,
	retryer *retry.Retryer,
	metrics Metrics,
	eventMetrics EventMetrics,
	logger *slog.Logger,
	config Config,
) (*Worker, error) {
	switch {
	case store == nil:
		return nil, errors.New("outbox store is required")
	case publisher == nil:
		return nil, errors.New("outbox Kafka publisher is required")
	case retryer == nil:
		return nil, errors.New("outbox retry policy is required")
	case metrics == nil:
		return nil, errors.New("outbox metrics are required")
	case eventMetrics == nil:
		return nil, errors.New("event metrics are required")
	case logger == nil:
		return nil, errors.New("outbox logger is required")
	case config.Topic == "":
		return nil, errors.New("outbox topic is required")
	case config.PollEvery <= 0 || config.BatchSize <= 0:
		return nil, errors.New("outbox poll interval and batch size must be positive")
	}
	return &Worker{
		store:        store,
		publisher:    publisher,
		retryer:      retryer,
		metrics:      metrics,
		eventMetrics: eventMetrics,
		logger:       logger,
		config:       config,
	}, nil
}

func (w *Worker) Start(ctx context.Context) error {
	if ctx == nil {
		return errors.New("outbox worker context is required")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started {
		return errors.New("outbox worker already started")
	}
	workerCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	w.cancel = cancel
	w.done = make(chan struct{})
	w.started = true
	go w.run(workerCtx)
	return nil
}

func (w *Worker) Stop(ctx context.Context) error {
	if ctx == nil {
		return errors.New("outbox worker stop context is required")
	}
	w.mu.Lock()
	if !w.started {
		w.mu.Unlock()
		return nil
	}
	cancel, done := w.cancel, w.done
	w.mu.Unlock()
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("stop outbox worker: %w", ctx.Err())
	}
}

func (w *Worker) run(ctx context.Context) {
	defer close(w.done)
	ticker := time.NewTicker(w.config.PollEvery)
	defer ticker.Stop()
	w.logLifecycle(ctx, "outbox publisher started", "poll_interval", w.config.PollEvery, "batch_size", w.config.BatchSize)
	defer w.logLifecycle(ctx, "outbox publisher stopped")

	w.processOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.processOnce(ctx)
		}
	}
}

func (w *Worker) processOnce(ctx context.Context) {
	ctx, span := otel.Tracer("trip-service").Start(ctx, "tripgo.outbox.process_batch")
	defer span.End()
	_, processErr := w.store.ProcessBatch(ctx, w.config.BatchSize, w.publish)
	stats, statsErr := w.store.PendingStats(ctx)
	if statsErr == nil {
		w.metrics.Pending(ctx, stats.Count)
		w.metrics.Age(ctx, time.Duration(stats.OldestAgeSeconds*float64(time.Second)))
	} else {
		w.logger.ErrorContext(ctx, "query outbox metrics state failed", "error", statsErr)
	}
	if processErr != nil {
		w.logger.ErrorContext(ctx, "process outbox batch failed", "error", processErr)
	}
}

func (w *Worker) logLifecycle(ctx context.Context, message string, args ...any) {
	ctx, span := otel.Tracer("trip-service").Start(ctx, "tripgo.outbox.lifecycle")
	defer span.End()
	w.logger.InfoContext(ctx, message, args...)
}

func (w *Worker) publish(ctx context.Context, event outbox.Event) (time.Duration, error) {
	err := w.publisher.Publish(ctx, kafka.Message{
		Topic: w.config.Topic,
		Key:   []byte(event.AggregateID.String()),
		Value: event.Payload,
		Headers: []kafka.Header{
			{Key: "event_type", Value: []byte(event.EventType)},
			{Key: "event_id", Value: []byte(event.ID.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
	})
	if err != nil {
		w.metrics.Published(ctx, "error")
		w.logger.WarnContext(ctx, "outbox event publish failed",
			"event_id", event.ID.String(),
			"event_type", event.EventType,
			"attempt", event.Attempts+1,
			"error", err,
		)
		return w.retryer.Delay(event.Attempts), err
	}
	w.metrics.Published(ctx, "ok")
	w.eventMetrics.EventPublished(ctx, event.EventType, "ok")
	return 0, nil
}
