package create_test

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
	"github.com/Znakous/template/internal/model"
	"github.com/Znakous/template/internal/usecase/trip/create"
)

type tripCacheInvalidatorFunc func(uuid.UUID)

func (f tripCacheInvalidatorFunc) Invalidate(id uuid.UUID) {
	f(id)
}

type tripEventNotifierFunc func(context.Context, trip.Trip) error

func (f tripEventNotifierFunc) NotifyCreated(ctx context.Context, created trip.Trip) error {
	return f(ctx, created)
}

func testUsecase(t *testing.T, ctrl *gomock.Controller) (
	*create.Usecase,
	*MocktxManager,
	*MocktripRepository,
	*MockstatusHistoryRepository,
	*Mockmetrics,
) {
	t.Helper()
	tx := NewMocktxManager(ctrl)
	trips := NewMocktripRepository(ctrl)
	history := NewMockstatusHistoryRepository(ctrl)
	idem := NewMockidempotencyRepository(ctrl)
	metrics := NewMockmetrics(ctrl)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	uc := create.New(tx, trips, history, idem, time.Second, metrics, logger)
	return uc, tx, trips, history, metrics
}

func runInTx() gomock.Matcher {
	return gomock.Any()
}

func validInput() create.Input {
	return create.Input{
		UserID:         uuid.New(),
		DriverID:       uuid.New(),
		StartLatitude:  55.0,
		StartLongitude: 37.0,
		EndLatitude:    56.0,
		EndLongitude:   38.0,
		Price:          100,
	}
}

func TestCreateFromCommand_DuplicateDoesNotCreateTrip(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tx := NewMocktxManager(ctrl)
	trips := NewMocktripRepository(ctrl)
	history := NewMockstatusHistoryRepository(ctrl)
	idempotency := NewMockidempotencyRepository(ctrl)
	metrics := NewMockmetrics(ctrl)
	processed := NewMockprocessedCommandsRepository(ctrl)
	commandID := uuid.New()
	uc := create.New(tx, trips, history, idempotency, time.Second, metrics,
		slog.New(slog.NewJSONHandler(io.Discard, nil)), processed)

	processed.EXPECT().Exists(gomock.Any(), commandID).Return(true, nil)
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, fn func(context.Context) error) error { return fn(context.Background()) },
	)

	out, duplicate, err := uc.CreateFromCommand(context.Background(), validInput(), commandID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !duplicate || out.Created {
		t.Fatalf("expected duplicate result, got output=%+v duplicate=%t", out, duplicate)
	}
}

func TestCreateFromCommand_CreatesTripAndInboxEntryInTransaction(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tx := NewMocktxManager(ctrl)
	trips := NewMocktripRepository(ctrl)
	history := NewMockstatusHistoryRepository(ctrl)
	idempotency := NewMockidempotencyRepository(ctrl)
	metrics := NewMockmetrics(ctrl)
	processed := NewMockprocessedCommandsRepository(ctrl)
	commandID := uuid.New()
	input := validInput()
	uc := create.New(tx, trips, history, idempotency, time.Second, metrics,
		slog.New(slog.NewJSONHandler(io.Discard, nil)), processed)
	var invalidatedID uuid.UUID
	uc.SetTripCacheInvalidator(tripCacheInvalidatorFunc(func(id uuid.UUID) {
		invalidatedID = id
	}))
	notified := false
	uc.SetTripEventNotifier(tripEventNotifierFunc(func(_ context.Context, created trip.Trip) error {
		notified = created.DriverID == input.DriverID
		return nil
	}))
	processed.EXPECT().Exists(gomock.Any(), commandID).Return(false, nil)
	processed.EXPECT().Create(gomock.Any(), commandID, gomock.Any()).Return(true, nil)

	gomock.InOrder(
		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, fn func(context.Context) error) error { return fn(context.Background()) },
		),
		trips.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil),
		history.EXPECT().Add(gomock.Any(), gomock.Any(), nil, trip.StatusActive, nil).Return(nil),
		metrics.EXPECT().TripCreated(gomock.Any()),
	)

	out, duplicate, err := uc.CreateFromCommand(context.Background(), input, commandID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if duplicate || !out.Created {
		t.Fatalf("expected created trip, got output=%+v duplicate=%t", out, duplicate)
	}
	if invalidatedID != out.Trip.ID {
		t.Fatalf("invalidated trip ID = %s, want %s", invalidatedID, out.Trip.ID)
	}
	if !notified {
		t.Fatal("trip.created event was not emitted for the created trip")
	}
}

func TestCreate_Success(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	uc, tx, trips, history, metrics := testUsecase(t, ctrl)
	var invalidatedID uuid.UUID
	uc.SetTripCacheInvalidator(tripCacheInvalidatorFunc(func(id uuid.UUID) {
		invalidatedID = id
	}))
	input := validInput()
	notified := false
	uc.SetTripEventNotifier(tripEventNotifierFunc(func(_ context.Context, created trip.Trip) error {
		notified = created.DriverID == input.DriverID
		return nil
	}))

	tx.EXPECT().Do(gomock.Any(), runInTx()).DoAndReturn(
		func(_ context.Context, fn func(context.Context) error) error { return fn(context.Background()) },
	)
	trips.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil)
	history.EXPECT().Add(gomock.Any(), gomock.Any(), nil, trip.StatusActive, nil).Return(nil)
	metrics.EXPECT().TripCreated(gomock.Any())

	out, err := uc.Create(context.Background(), input, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !out.Created {
		t.Fatal("expected created trip")
	}
	if out.Trip.Status != trip.StatusActive {
		t.Fatalf("expected status %q, got %q", trip.StatusActive, out.Trip.Status)
	}
	if invalidatedID != out.Trip.ID {
		t.Fatalf("invalidated trip ID = %s, want %s", invalidatedID, out.Trip.ID)
	}
	if !notified {
		t.Fatal("trip.created event was not emitted for the created trip")
	}
}

func TestCreate_InsertsTripBeforeIdempotencyKey(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tx := NewMocktxManager(ctrl)
	trips := NewMocktripRepository(ctrl)
	history := NewMockstatusHistoryRepository(ctrl)
	idempotency := NewMockidempotencyRepository(ctrl)
	metrics := NewMockmetrics(ctrl)
	uc := create.New(tx, trips, history, idempotency, time.Second, metrics, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	key := uuid.MustParse("395c114a-b4e9-4cec-aae5-2c64f28f7472")
	in := create.Input{
		UserID:         uuid.MustParse("5cb72c04-7650-45c9-a79b-bcdba0631e0e"),
		DriverID:       uuid.MustParse("8860b315-ec86-42eb-a17c-7c163d721ff7"),
		StartLatitude:  59.9398,
		StartLongitude: 30.3146,
		EndLatitude:    59.929,
		EndLongitude:   30.3626,
		Price:          1450,
	}

	gomock.InOrder(
		idempotency.EXPECT().Get(gomock.Any(), key).Return(
			model.IdempotencyRecord{}, trip.ErrIdempotencyKeyNotFound,
		),
		tx.EXPECT().Do(gomock.Any(), runInTx()).DoAndReturn(
			func(_ context.Context, fn func(context.Context) error) error { return fn(context.Background()) },
		),
		trips.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil),
		idempotency.EXPECT().Create(gomock.Any(), key, gomock.Any(), gomock.Any()).Return(nil),
		history.EXPECT().Add(gomock.Any(), gomock.Any(), nil, trip.StatusActive, nil).Return(nil),
		metrics.EXPECT().TripCreated(gomock.Any()),
	)

	out, err := uc.Create(context.Background(), in, &key)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !out.Created {
		t.Fatal("expected created trip")
	}
}

func TestCreate_DriverBusy(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	uc, tx, trips, _, _ := testUsecase(t, ctrl)

	tx.EXPECT().Do(gomock.Any(), runInTx()).DoAndReturn(
		func(_ context.Context, fn func(context.Context) error) error { return fn(context.Background()) },
	)
	trips.EXPECT().Create(gomock.Any(), gomock.Any()).Return(trip.ErrDriverBusy)

	_, err := uc.Create(context.Background(), validInput(), nil)
	if !errors.Is(err, trip.ErrDriverBusy) {
		t.Fatalf("expected ErrDriverBusy, got %v", err)
	}
}

func TestCreate_InvalidInput(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	uc, _, _, _, _ := testUsecase(t, ctrl)

	in := validInput()
	in.UserID = uuid.Nil

	_, err := uc.Create(context.Background(), in, nil)
	var validationErr *trip.ValidationError
	if !errors.As(err, &validationErr) {
		t.Fatalf("expected *ValidationError, got %v", err)
	}
	if validationErr.Field != "user_id" {
		t.Fatalf("expected field user_id, got %q", validationErr.Field)
	}
}

func TestCreate_RepositoryError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	uc, tx, trips, _, metrics := testUsecase(t, ctrl)

	metrics.EXPECT().TripCreated(gomock.Any()).Times(0)
	tx.EXPECT().Do(gomock.Any(), runInTx()).DoAndReturn(
		func(_ context.Context, fn func(context.Context) error) error { return fn(context.Background()) },
	)
	trips.EXPECT().Create(gomock.Any(), gomock.Any()).Return(errors.New("db exploded"))

	_, err := uc.Create(context.Background(), validInput(), nil)
	if err == nil {
		t.Fatal("expected error")
	}
}
