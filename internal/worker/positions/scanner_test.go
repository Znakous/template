package positions

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"

	"github.com/Znakous/template/internal/model"
)

func TestScannerDeduplicatesAcrossTicks(t *testing.T) {
	trip := model.StaleTrip{TripID: uuid.New(), DriverID: uuid.New()}
	ticker := &testTicker{ticks: make(chan time.Time, 2)}
	metrics, observer := newTestMetrics(t)
	entered := make(chan struct{}, 1)
	release := make(chan struct{}, 1)
	requester := newRequesterMock(t, 1, entered, release)
	pool := newTestPool(t, newFinderMock(t, []model.StaleTrip{trip}), requester, testClock{ticker}, 1, 2, metrics)
	if err := pool.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	ticker.ticks <- time.Now()
	awaitSignal(t, entered)
	ticker.ticks <- time.Now()
	awaitCount(t, observer, "duplicate", 1)

	release <- struct{}{}
	stopPool(t, pool)
}

func TestScannerStopsOnlyWhenPoolIsStopped(t *testing.T) {
	parentCtx, cancelParent := context.WithCancel(context.Background())
	defer cancelParent()
	ticker := &testTicker{ticks: make(chan time.Time, 1)}
	finder := NewMockStaleTripFinder(gomock.NewController(t))
	entered := make(chan struct{})
	scanCanceled := make(chan struct{})
	finder.EXPECT().FindStaleTrips(gomock.Any(), time.Minute).DoAndReturn(
		func(ctx context.Context, _ time.Duration) ([]model.StaleTrip, error) {
			close(entered)
			<-ctx.Done()
			close(scanCanceled)
			return nil, ctx.Err()
		},
	).Times(1)
	metrics, _ := newTestMetrics(t)
	pool := newTestPool(t, finder, newRequesterMock(t, 0, nil, nil), testClock{ticker}, 1, 1, metrics)
	if err := pool.Start(parentCtx); err != nil {
		t.Fatal(err)
	}
	ticker.ticks <- time.Now()
	awaitSignal(t, entered)

	cancelParent()
	awaitSignal(t, parentCtx.Done())
	select {
	case <-scanCanceled:
		t.Fatal("scanner context was canceled with its parent before HTTP drain")
	case <-time.After(50 * time.Millisecond):
	}

	stopPool(t, pool)
	awaitSignal(t, scanCanceled)
}

func TestDuplicateMetricDoesNotHoldQueueMutex(t *testing.T) {
	metrics := NewMockMetrics(gomock.NewController(t))
	entered := make(chan struct{})
	release := make(chan struct{})
	metrics.EXPECT().StaleCheck(gomock.Any(), "queued").Times(1)
	metrics.EXPECT().StaleCheck(gomock.Any(), "duplicate").DoAndReturn(func(context.Context, string) {
		close(entered)
		<-release
	}).Times(1)
	metrics.EXPECT().QueueSize(gomock.Any(), gomock.Any()).AnyTimes()
	metrics.EXPECT().ActiveWorkers(gomock.Any(), gomock.Any()).AnyTimes()
	metrics.EXPECT().PositionRequest(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes()
	pool := newTestPool(t, newFinderMock(t, nil), newRequesterMock(t, 0, nil, nil), nil, 1, 1, metrics)
	trip := model.StaleTrip{TripID: uuid.New(), DriverID: uuid.New()}
	ctx := context.Background()

	pool.enqueue(ctx, trip, trace.SpanContext{})
	enqueueDone := make(chan struct{})
	go func() {
		pool.enqueue(ctx, trip, trace.SpanContext{})
		close(enqueueDone)
	}()
	awaitSignal(t, entered)

	cancelDone := make(chan struct{})
	go func() {
		pool.Cancel(ctx, trip.TripID)
		close(cancelDone)
	}()
	select {
	case <-cancelDone:
	case <-time.After(time.Second):
		close(release)
		<-enqueueDone
		<-cancelDone
		t.Fatal("Cancel blocked while duplicate metric was recorded")
	}

	close(release)
	awaitSignal(t, enqueueDone)
	if got := len(pool.enqueued); got != 0 {
		t.Fatalf("enqueued task count = %d, want 0 after Cancel", got)
	}
}

func TestScannerDropsWhenQueueIsFull(t *testing.T) {
	metrics, observer := newTestMetrics(t)
	pool := newTestPool(t, newFinderMock(t, nil), newRequesterMock(t, 0, nil, nil), nil, 1, 1, metrics)
	ctx := context.Background()
	pool.enqueue(ctx, model.StaleTrip{TripID: uuid.New()}, trace.SpanContext{})
	pool.enqueue(ctx, model.StaleTrip{TripID: uuid.New()}, trace.SpanContext{})

	if got := observer.count("dropped"); got != 1 {
		t.Fatalf("dropped count = %d, want 1", got)
	}
	if got := len(pool.queue); got != 1 {
		t.Fatalf("queue length = %d, want 1", got)
	}
}

func TestCoordinateCancelsQueuedRequest(t *testing.T) {
	metrics, observer := newTestMetrics(t)
	requester := newRequesterMock(t, 0, nil, nil)
	pool := newTestPool(t, newFinderMock(t, nil), requester, nil, 1, 1, metrics)
	trip := model.StaleTrip{TripID: uuid.New(), DriverID: uuid.New()}
	pool.enqueue(context.Background(), trip, trace.SpanContext{})
	pool.Cancel(context.Background(), trip.TripID)
	close(pool.queue)
	pool.worker(context.Background())

	if got := observer.requestCount("cancelled"); got != 1 {
		t.Fatalf("cancelled count = %d, want 1", got)
	}
}
