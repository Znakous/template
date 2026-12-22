package finish_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Znakous/template/internal/domain/trip"
	"github.com/Znakous/template/internal/usecase/trip/finish"
)

type tripCacheInvalidatorFunc func(uuid.UUID)

func (f tripCacheInvalidatorFunc) Invalidate(id uuid.UUID) {
	f(id)
}

type tripEventNotifierFunc func(context.Context, trip.Trip) error

func (f tripEventNotifierFunc) NotifyCompleted(ctx context.Context, completed trip.Trip) error {
	return f(ctx, completed)
}

func newUsecase(t *testing.T, ctrl *gomock.Controller) (
	*finish.Usecase,
	*MocktxManager,
	*MocktripRepository,
	*Mockmetrics,
) {
	t.Helper()
	tx := NewMocktxManager(ctrl)
	trips := NewMocktripRepository(ctrl)
	history := NewMockstatusHistoryRepository(ctrl)
	metrics := NewMockmetrics(ctrl)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	uc := finish.New(tx, trips, history, time.Second, metrics, logger, nil, nil)
	return uc, tx, trips, metrics
}

func TestFinish_Success(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	tx := NewMocktxManager(ctrl)
	trips := NewMocktripRepository(ctrl)
	history := NewMockstatusHistoryRepository(ctrl)
	metrics := NewMockmetrics(ctrl)
	outbox := NewMockcompletionEventStore(ctrl)
	streams := NewMocktripFinishedNotifier(ctrl)
	uc := finish.New(
		tx, trips, history, time.Second, metrics,
		slog.New(slog.NewJSONHandler(io.Discard, nil)), outbox, streams,
	)
	var invalidatedID uuid.UUID
	uc.SetTripCacheInvalidator(tripCacheInvalidatorFunc(func(id uuid.UUID) {
		invalidatedID = id
	}))
	finished := trip.Trip{
		ID:        uuid.New(),
		Status:    trip.StatusActive,
		StartedAt: time.Now().UTC(),
	}
	notified := false
	uc.SetTripEventNotifier(tripEventNotifierFunc(func(_ context.Context, completed trip.Trip) error {
		notified = completed.ID == finished.ID
		return nil
	}))

	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, fn func(context.Context) error) error { return fn(context.Background()) },
	)
	trips.EXPECT().Finish(gomock.Any(), gomock.Any(), gomock.Any()).Return(finished, nil)
	history.EXPECT().Add(gomock.Any(), gomock.Any(), gomock.Any(), trip.StatusCompleted, nil).Return(nil)
	outbox.EXPECT().StoreTripCompleted(gomock.Any(), finished).Return(nil)
	metrics.EXPECT().TripCompleted(gomock.Any())
	streams.EXPECT().Finish(finished.ID)

	got, err := uc.Finish(context.Background(), finished.ID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.ID != finished.ID {
		t.Fatalf("expected trip %s, got %s", finished.ID, got.ID)
	}
	if invalidatedID != finished.ID {
		t.Fatalf("invalidated trip ID = %s, want %s", invalidatedID, finished.ID)
	}
	if !notified {
		t.Fatal("trip.completed event was not emitted for the completed trip")
	}
}

func TestFinish_OutboxFailureRollsBackTrip(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	transactions := NewMocktxManager(ctrl)
	trips := NewMocktripRepository(ctrl)
	history := NewMockstatusHistoryRepository(ctrl)
	metrics := NewMockmetrics(ctrl)
	outbox := NewMockcompletionEventStore(ctrl)
	uc := finish.New(
		transactions, trips, history, time.Second, metrics,
		slog.New(slog.NewJSONHandler(io.Discard, nil)), outbox, nil,
	)
	completed := trip.Trip{ID: uuid.New(), Status: trip.StatusCompleted}
	outboxErr := errors.New("database unavailable")

	transactions.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, fn func(context.Context) error) error { return fn(context.Background()) },
	)
	trips.EXPECT().Finish(gomock.Any(), completed.ID, gomock.Any()).Return(completed, nil)
	history.EXPECT().Add(gomock.Any(), completed.ID, gomock.Any(), trip.StatusCompleted, nil).Return(nil)
	outbox.EXPECT().StoreTripCompleted(gomock.Any(), completed).Return(outboxErr)
	metrics.EXPECT().TripCompleted(gomock.Any()).Times(0)

	if _, err := uc.Finish(context.Background(), completed.ID); !errors.Is(err, outboxErr) {
		t.Fatalf("Finish() error = %v, want wrapped outbox error %v", err, outboxErr)
	}
}

func TestFinish_Completed(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	uc, tx, trips, metrics := newUsecase(t, ctrl)

	metrics.EXPECT().TripCompleted(gomock.Any()).Times(0)
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, fn func(context.Context) error) error { return fn(context.Background()) },
	)
	trips.EXPECT().Finish(gomock.Any(), gomock.Any(), gomock.Any()).Return(trip.Trip{}, trip.ErrTripCompleted)

	_, err := uc.Finish(context.Background(), uuid.New())
	if !errors.Is(err, trip.ErrTripCompleted) {
		t.Fatalf("expected ErrTripCompleted, got %v", err)
	}
}

func TestFinish_NotFound(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	uc, tx, trips, _ := newUsecase(t, ctrl)

	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, fn func(context.Context) error) error { return fn(context.Background()) },
	)
	trips.EXPECT().Finish(gomock.Any(), gomock.Any(), gomock.Any()).Return(trip.Trip{}, trip.ErrTripNotFound)

	_, err := uc.Finish(context.Background(), uuid.New())
	if !errors.Is(err, trip.ErrTripNotFound) {
		t.Fatalf("expected ErrTripNotFound, got %v", err)
	}
}
