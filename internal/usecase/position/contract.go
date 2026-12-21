package position

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/domain/trip"
	"github.com/Znakous/template/internal/model"
)

type repository interface {
	Save(ctx context.Context, position model.TripPosition) (model.TripPosition, error)
	List(ctx context.Context, tripID uuid.UUID) ([]model.TripPosition, error)
	FindStaleTrips(ctx context.Context, staleAfter time.Duration) ([]model.StaleTrip, error)
}

type txManager interface {
	Do(ctx context.Context, fn func(ctx context.Context) error) error
}

type tripRepository interface {
	GetByID(ctx context.Context, id uuid.UUID) (trip.Trip, error)
}

type metrics interface {
	PositionSaved(ctx context.Context)
}

type positionPublisher interface {
	Publish(position model.TripPosition)
}

type tripCacheInvalidator interface {
	Invalidate(tripID uuid.UUID)
}
