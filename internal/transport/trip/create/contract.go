//go:generate go tool mockgen -source contract.go -destination ../../../http/trip/create/mocks_test.go -package create_test -mock_names TripsUsecase=MocktripsUsecase
//go:generate go tool mockgen -source contract.go -destination ../../../grpc/trip/create/mocks_test.go -package create -mock_names TripsUsecase=MocktripsUsecase
package create

import (
	"context"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/usecase/trip/create"
)

type TripsUsecase interface {
	Create(ctx context.Context, in create.Input, idempotencyKey *uuid.UUID) (create.Output, error)
}
