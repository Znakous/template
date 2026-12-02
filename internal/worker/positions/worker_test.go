package positions

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	"github.com/Znakous/template/internal/model"
)

func TestWorkerPoolUsesConfiguredCountAndDrainsQueue(t *testing.T) {
	const workerCount = 3
	const taskCount = 6
	metrics, _ := newTestMetrics(t)
	entered := make(chan struct{}, taskCount)
	release := make(chan struct{}, taskCount)
	requester := newRequesterMock(t, taskCount, entered, release)
	ticker := &testTicker{ticks: make(chan time.Time)}
	pool := newTestPool(t, newFinderMock(t, nil), requester, testClock{ticker}, workerCount, taskCount, metrics)
	for range taskCount {
		pool.enqueue(context.Background(), model.StaleTrip{TripID: uuid.New(), DriverID: uuid.New()}, trace.SpanContext{})
	}
	if err := pool.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	for range workerCount {
		awaitSignal(t, entered)
	}
	for range taskCount {
		release <- struct{}{}
	}
	for range taskCount - workerCount {
		awaitSignal(t, entered)
	}
	stopPool(t, pool)
}
