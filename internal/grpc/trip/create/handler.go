package create

import (
	"context"

	"github.com/Znakous/template/internal/domain/trip"
	tripv1 "github.com/Znakous/template/internal/generated/trip/v1"
	grpcconvert "github.com/Znakous/template/internal/grpc/convert"
	grpcdomainerror "github.com/Znakous/template/internal/grpc/domainerror"
	createcontract "github.com/Znakous/template/internal/transport/trip/create"
)

type Handler struct {
	trips createcontract.TripsUsecase
}

func New(trips createcontract.TripsUsecase) *Handler {
	return &Handler{trips: trips}
}

func (h *Handler) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	userID, err := grpcconvert.ParseUUID(req.GetUserId(), "user_id")
	if err != nil {
		return nil, err
	}
	driverID, err := grpcconvert.ParseUUID(req.GetDriverId(), "driver_id")
	if err != nil {
		return nil, err
	}
	if req.GetStartPoint() == nil || req.GetEndPoint() == nil {
		return nil, grpcdomainerror.Status(&trip.ValidationError{Field: "coordinates", Message: "start_point and end_point are required"})
	}

	out, err := h.trips.Create(ctx, grpcconvert.CreateTripInput(req, userID, driverID), nil)
	if err != nil {
		return nil, grpcdomainerror.Status(err)
	}
	return grpcconvert.Trip(out.Trip), nil
}
