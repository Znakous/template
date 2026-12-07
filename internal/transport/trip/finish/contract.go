//go:generate go tool mockgen -source contract.go -destination ../../../http/trip/finish/mocks_test.go -package finish_test -mock_names TripsUsecase=MocktripsUsecase
//go:generate go tool mockgen -source contract.go -destination ../../../grpc/trip/finish/mocks_test.go -package finish -mock_names TripsUsecase=MocktripsUsecase
package finish

import (
	"context"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/domain/trip"
)

type TripsUsecase interface {
	Finish(ctx context.Context, id uuid.UUID) (trip.Trip, error)
}
