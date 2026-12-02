package positions

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/domain/trip"
	tripv1 "github.com/Znakous/template/internal/generated/trip/v1"
	grpcconvert "github.com/Znakous/template/internal/grpc/convert"
	grpcdomainerror "github.com/Znakous/template/internal/grpc/domainerror"
	positionscontract "github.com/Znakous/template/internal/transport/positions"
)

type Handler struct {
	positions positionscontract.Usecase
	canceller positionscontract.Canceller
}

func New(positions positionscontract.Usecase, canceller positionscontract.Canceller) *Handler {
	return &Handler{positions: positions, canceller: canceller}
}

func (h *Handler) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	tripID, err := validateAddPositionRequest(req)
	if err != nil {
		return nil, err
	}

	position, err := h.positions.Save(ctx, grpcconvert.AddPositionInput(req, tripID))
	if err != nil {
		return nil, grpcdomainerror.Status(err)
	}
	if h.canceller != nil {
		h.canceller.Cancel(ctx, position.TripID)
	}
	return grpcconvert.Position(position), nil
}

func validateAddPositionRequest(req *tripv1.AddPositionRequest) (uuid.UUID, error) {
	tripID, err := grpcconvert.ParseUUID(req.GetTripId(), "trip_id")
	if err != nil {
		return uuid.Nil, err
	}
	if req.GetCoordinates() == nil {
		return uuid.Nil, grpcdomainerror.Status(&trip.ValidationError{Field: "coordinates", Message: "must not be empty"})
	}
	latitude := req.GetCoordinates().GetLatitude()
	longitude := req.GetCoordinates().GetLongitude()
	if latitude < -90 || latitude > 90 || longitude < -180 || longitude > 180 {
		return uuid.Nil, grpcdomainerror.Status(&trip.ValidationError{Field: "coordinates", Message: "latitude or longitude is out of range"})
	}

	if req.GetRecordedAt() != nil {
		if !req.GetRecordedAt().IsValid() {
			return uuid.Nil, grpcdomainerror.Status(&trip.ValidationError{Field: "recorded_at", Message: "must be a valid timestamp"})
		}
		if req.GetRecordedAt().AsTime().After(time.Now().UTC().Add(time.Minute)) {
			return uuid.Nil, grpcdomainerror.Status(&trip.ValidationError{Field: "recorded_at", Message: "must not be in the future"})
		}
	}

	return tripID, nil
}

func (h *Handler) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	tripID, err := grpcconvert.ParseUUID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, err
	}
	positions, err := h.positions.List(ctx, tripID)
	if err != nil {
		return nil, grpcdomainerror.Status(err)
	}

	from := req.GetFrom()
	to := req.GetTo()
	response := &tripv1.ListPositionsResponse{Positions: make([]*tripv1.Position, 0, len(positions))}
	for _, position := range positions {
		if from != nil && position.RecordedAt.Before(from.AsTime()) {
			continue
		}
		if to != nil && position.RecordedAt.After(to.AsTime()) {
			continue
		}
		response.Positions = append(response.Positions, grpcconvert.Position(position))
		if req.GetLimit() > 0 && int32(len(response.Positions)) >= req.GetLimit() {
			break
		}
	}
	return response, nil
}
