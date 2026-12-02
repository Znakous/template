package positions

import (
	"context"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/model"
)

type Usecase interface {
	Save(ctx context.Context, position model.TripPosition) (model.TripPosition, error)
	List(ctx context.Context, tripID uuid.UUID) ([]model.TripPosition, error)
}

type Canceller interface {
	Cancel(ctx context.Context, tripID uuid.UUID)
}
