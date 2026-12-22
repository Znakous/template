package outbox

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Znakous/template/internal/infra/kafka"
	repoOutbox "github.com/Znakous/template/internal/repository/outbox"
	"github.com/Znakous/template/internal/retry"
)

func newTestRetryer(t *testing.T) *retry.Retryer {
	t.Helper()
	retryer, err := retry.NewWithDependencies(
		retry.Config{MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2, Jitter: 0.1},
		func() float64 { return 0.5 },
		func(context.Context, time.Duration) error { return nil },
	)
	if err != nil {
		t.Fatal(err)
	}
	return retryer
}

func newTestWorker(
	t *testing.T,
	store Store,
	publisher Publisher,
	metrics Metrics,
	eventMetrics EventMetrics,
) *Worker {
	t.Helper()
	worker, err := New(
		store,
		publisher,
		newTestRetryer(t),
		metrics,
		eventMetrics,
		slog.New(slog.NewJSONHandler(io.Discard, nil)),
		Config{Topic: "trip.events", PollEvery: time.Hour, BatchSize: 10},
	)
	if err != nil {
		t.Fatal(err)
	}
	return worker
}

func TestPublishCompletedOutboxEvent(t *testing.T) {
	ctrl := gomock.NewController(t)
	store := NewMockStore(ctrl)
	publisher := NewMockPublisher(ctrl)
	metrics := NewMockMetrics(ctrl)
	eventMetrics := NewMockEventMetrics(ctrl)
	worker := newTestWorker(t, store, publisher, metrics, eventMetrics)
	event := repoOutbox.Event{
		ID: uuid.New(), AggregateID: uuid.New(), EventType: "trip.completed",
		Payload: []byte(`{"event_id":"stable"}`), Attempts: 2,
	}

	publisher.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, message kafka.Message) error {
			if message.Topic != "trip.events" || string(message.Key) != event.AggregateID.String() {
				t.Errorf("unexpected Kafka topic or key: %+v", message)
			}
			if string(message.Value) != string(event.Payload) {
				t.Errorf("unexpected Kafka payload: %s", message.Value)
			}
			headers := make(map[string]string, len(message.Headers))
			for _, header := range message.Headers {
				headers[header.Key] = string(header.Value)
			}
			if headers["event_type"] != event.EventType || headers["event_id"] != event.ID.String() ||
				headers["content-type"] != "application/json" {
				t.Errorf("unexpected Kafka headers: %v", headers)
			}
			return nil
		},
	)
	metrics.EXPECT().Published(gomock.Any(), "ok")
	eventMetrics.EXPECT().EventPublished(gomock.Any(), event.EventType, "ok")

	delay, err := worker.publish(context.Background(), event)
	if err != nil {
		t.Fatalf("publish event: %v", err)
	}
	if delay != 0 {
		t.Fatalf("expected no retry delay, got %s", delay)
	}
}

func TestPublishFailureReturnsRetryDelay(t *testing.T) {
	ctrl := gomock.NewController(t)
	store := NewMockStore(ctrl)
	publisher := NewMockPublisher(ctrl)
	metrics := NewMockMetrics(ctrl)
	eventMetrics := NewMockEventMetrics(ctrl)
	worker := newTestWorker(t, store, publisher, metrics, eventMetrics)
	event := repoOutbox.Event{ID: uuid.New(), AggregateID: uuid.New(), EventType: "trip.completed", Attempts: 1}
	publisherErr := errors.New("broker unavailable")

	publisher.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(publisherErr)
	metrics.EXPECT().Published(gomock.Any(), "error")

	delay, err := worker.publish(context.Background(), event)
	if !errors.Is(err, publisherErr) {
		t.Fatalf("expected broker error, got %v", err)
	}
	if delay < 180*time.Millisecond || delay > 220*time.Millisecond {
		t.Fatalf("expected second retry delay near 200ms, got %s", delay)
	}
}

func TestWorkerStartAndStop(t *testing.T) {
	ctrl := gomock.NewController(t)
	store := NewMockStore(ctrl)
	publisher := NewMockPublisher(ctrl)
	metrics := NewMockMetrics(ctrl)
	eventMetrics := NewMockEventMetrics(ctrl)
	worker := newTestWorker(t, store, publisher, metrics, eventMetrics)
	processed := make(chan struct{}, 1)

	store.EXPECT().ProcessBatch(gomock.Any(), 10, gomock.Any()).DoAndReturn(
		func(context.Context, int, repoOutbox.Publisher) (int, error) {
			processed <- struct{}{}
			return 0, nil
		},
	)
	store.EXPECT().PendingStats(gomock.Any()).Return(repoOutbox.PendingStats{
		Count: 1, OldestAgeSeconds: 2.5,
	}, nil)
	metrics.EXPECT().Pending(gomock.Any(), int64(1))
	metrics.EXPECT().Age(gomock.Any(), 2500*time.Millisecond)

	if err := worker.Start(context.Background()); err != nil {
		t.Fatalf("start worker: %v", err)
	}
	select {
	case <-processed:
	case <-time.After(time.Second):
		t.Fatal("worker did not process its initial batch")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := worker.Stop(ctx); err != nil {
		t.Fatalf("stop worker: %v", err)
	}
}
