//go:generate go tool mockgen -source contract.go -destination ../../grpc/positions/mocks_test.go -package positions_test -mock_names Usecase=Mockusecase,Canceller=Mockcanceller,TripReader=MocktripReader
package positions

import (
	"context"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/domain/trip"
	"github.com/Znakous/template/internal/model"
)

type Usecase interface {
	Save(ctx context.Context, position model.TripPosition) (model.TripPosition, error)
	List(ctx context.Context, tripID uuid.UUID) ([]model.TripPosition, error)
}

type Canceller interface {
	Cancel(ctx context.Context, tripID uuid.UUID)
}

type TripReader interface {
	Get(ctx context.Context, tripID uuid.UUID) (trip.Trip, error)
}
