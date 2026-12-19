package finish

import (
	"context"

	tripv1 "github.com/Znakous/template/internal/generated/trip/v1"
	grpcconvert "github.com/Znakous/template/internal/grpc/convert"
	grpcdomainerror "github.com/Znakous/template/internal/grpc/domainerror"
	finishcontract "github.com/Znakous/template/internal/transport/trip/finish"
)

type Handler struct {
	trips finishcontract.TripsUsecase
}

func New(trips finishcontract.TripsUsecase) *Handler {
	return &Handler{trips: trips}
}

func (h *Handler) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	id, err := grpcconvert.ParseUUID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, err
	}
	t, err := h.trips.Finish(ctx, id)
	if err != nil {
		return nil, grpcdomainerror.Status(err)
	}
	return grpcconvert.Trip(t), nil
}
