package get

import (
	"context"

	tripv1 "github.com/Znakous/template/internal/generated/trip/v1"
	grpcconvert "github.com/Znakous/template/internal/grpc/convert"
	grpcdomainerror "github.com/Znakous/template/internal/grpc/domainerror"
	getcontract "github.com/Znakous/template/internal/transport/trip/get"
)

type Handler struct {
	trips getcontract.TripsUsecase
}

func New(trips getcontract.TripsUsecase) *Handler {
	return &Handler{trips: trips}
}

func (h *Handler) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	id, err := grpcconvert.ParseUUID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, err
	}
	t, err := h.trips.Get(ctx, id)
	if err != nil {
		return nil, grpcdomainerror.Status(err)
	}
	return grpcconvert.Trip(t), nil
}
