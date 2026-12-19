package domainerror

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Znakous/template/internal/domain/trip"
)

func Status(err error) error {
	var validationErr *trip.ValidationError
	switch {
	case errors.As(err, &validationErr):
		return status.Error(codes.InvalidArgument, validationErr.Error())
	case errors.Is(err, trip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, "Driver already has an active trip")
	case errors.Is(err, trip.ErrIdempotencyConflict):
		return status.Error(codes.AlreadyExists, "Idempotency-Key was already used with a different request body")
	case errors.Is(err, trip.ErrTripNotFound):
		return status.Error(codes.NotFound, "Trip not found")
	case errors.Is(err, trip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, "Operation is not allowed for a completed trip")
	default:
		return status.Error(codes.Internal, "Internal server error")
	}
}
