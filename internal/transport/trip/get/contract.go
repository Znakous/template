//go:generate go tool mockgen -source contract.go -destination ../../../http/trip/get/mocks_test.go -package get_test -mock_names TripsUsecase=MocktripsUsecase
//go:generate go tool mockgen -source contract.go -destination ../../../grpc/trip/get/mocks_test.go -package get -mock_names TripsUsecase=MocktripsUsecase
package get

import (
	"context"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/domain/trip"
)

type TripsUsecase interface {
	Get(ctx context.Context, id uuid.UUID) (trip.Trip, error)
}
