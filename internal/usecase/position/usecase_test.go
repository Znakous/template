package position

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/domain/trip"
	"github.com/Znakous/template/internal/model"
)

type repositoryStub struct {
	saved    model.TripPosition
	listed   []model.TripPosition
	stale    []model.StaleTrip
	saveErr  error
	listErr  error
	staleErr error
	saveCall int
	listCall int
}

func (s *repositoryStub) Save(_ context.Context, position model.TripPosition) (model.TripPosition, error) {
	s.saveCall++
	if s.saveErr != nil {
		return model.TripPosition{}, s.saveErr
	}
	if s.saved.ID == 0 {
		position.ID = 1
		return position, nil
	}
	return s.saved, nil
}

func (s *repositoryStub) List(context.Context, uuid.UUID) ([]model.TripPosition, error) {
	s.listCall++
	return s.listed, s.listErr
}

func (s *repositoryStub) FindStaleTrips(context.Context, time.Duration) ([]model.StaleTrip, error) {
	return s.stale, s.staleErr
}

type tripRepositoryStub struct {
	trip trip.Trip
	err  error
}

func (s tripRepositoryStub) GetByID(context.Context, uuid.UUID) (trip.Trip, error) {
	return s.trip, s.err
}

type txManagerStub struct {
	calls int
	err   error
}

func (s *txManagerStub) Do(ctx context.Context, fn func(context.Context) error) error {
	s.calls++
	if s.err != nil {
		return s.err
	}
	return fn(ctx)
}

type metricsStub struct {
	saved int
}

type cacheInvalidatorStub struct {
	invalidatedID uuid.UUID
}

func (s *cacheInvalidatorStub) Invalidate(id uuid.UUID) {
	s.invalidatedID = id
}

func (s *metricsStub) PositionSaved(context.Context) {
	s.saved++
}

func TestSavePositionUsesTransactionAndRecordsMetric(t *testing.T) {
	ctx := context.Background()
	tx := &txManagerStub{}
	repository := &repositoryStub{}
	metrics := &metricsStub{}
	cache := &cacheInvalidatorStub{}
	usecase := New(tx, repository, tripRepositoryStub{}, time.Second, metrics)
	usecase.SetTripCacheInvalidator(cache)
	position := model.TripPosition{TripID: uuid.New(), RecordedAt: time.Now().UTC()}

	saved, err := usecase.Save(ctx, position)
	if err != nil {
		t.Fatal(err)
	}
	if tx.calls != 1 || repository.saveCall != 1 {
		t.Fatalf("transaction/repository calls = %d/%d, want 1/1", tx.calls, repository.saveCall)
	}
	if saved.ID != 1 || metrics.saved != 1 {
		t.Fatalf("saved position id/metric calls = %d/%d, want 1/1", saved.ID, metrics.saved)
	}
	if cache.invalidatedID != position.TripID {
		t.Fatalf("invalidated trip ID = %s, want %s", cache.invalidatedID, position.TripID)
	}
}

func TestSavePositionDoesNotRecordMetricOnFailure(t *testing.T) {
	tx := &txManagerStub{err: errors.New("transaction failed")}
	repository := &repositoryStub{}
	metrics := &metricsStub{}
	usecase := New(tx, repository, tripRepositoryStub{}, time.Second, metrics)

	if _, err := usecase.Save(context.Background(), model.TripPosition{}); err == nil {
		t.Fatal("Save returned nil error, want transaction error")
	}
	if metrics.saved != 0 {
		t.Fatalf("PositionSaved calls = %d, want 0", metrics.saved)
	}
}

func TestListPositionsRequiresExistingTrip(t *testing.T) {
	repository := &repositoryStub{}
	usecase := New(
		&txManagerStub{},
		repository,
		tripRepositoryStub{err: trip.ErrTripNotFound},
		time.Second,
		&metricsStub{},
	)

	_, err := usecase.List(context.Background(), uuid.New())
	if !errors.Is(err, trip.ErrTripNotFound) {
		t.Fatalf("List error = %v, want trip not found", err)
	}
	if repository.listCall != 0 {
		t.Fatalf("position list calls = %d, want 0", repository.listCall)
	}
}
