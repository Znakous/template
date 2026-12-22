package positions

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Znakous/template/internal/domain/trip"
	tripv1 "github.com/Znakous/template/internal/generated/trip/v1"
	grpcconvert "github.com/Znakous/template/internal/grpc/convert"
	grpcdomainerror "github.com/Znakous/template/internal/grpc/domainerror"
	"github.com/Znakous/template/internal/positionstream"
	positionscontract "github.com/Znakous/template/internal/transport/positions"
)

const validTimestampMessage = "must be a valid timestamp"

type Handler struct {
	positions positionscontract.Usecase
	canceller positionscontract.Canceller
	streams   *positionstream.Hub
	trips     positionscontract.TripReader
}

func New(
	positions positionscontract.Usecase,
	canceller positionscontract.Canceller,
	streams *positionstream.Hub,
	trips positionscontract.TripReader,
) *Handler {
	return &Handler{positions: positions, canceller: canceller, streams: streams, trips: trips}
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
	if !(latitude >= -90 && latitude <= 90 && longitude >= -180 && longitude <= 180) {
		return uuid.Nil, grpcdomainerror.Status(&trip.ValidationError{Field: "coordinates", Message: "latitude or longitude is out of range"})
	}

	if req.GetRecordedAt() != nil {
		if !req.GetRecordedAt().IsValid() {
			return uuid.Nil, grpcdomainerror.Status(&trip.ValidationError{Field: "recorded_at", Message: validTimestampMessage})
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
	if from := req.GetFrom(); from != nil && !from.IsValid() {
		return nil, grpcdomainerror.Status(&trip.ValidationError{Field: "from", Message: validTimestampMessage})
	}
	if to := req.GetTo(); to != nil && !to.IsValid() {
		return nil, grpcdomainerror.Status(&trip.ValidationError{Field: "to", Message: validTimestampMessage})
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
		if req.GetLimit() > 0 && len(response.Positions) >= int(req.GetLimit()) {
			break
		}
	}
	return response, nil
}

func (h *Handler) WatchTripPositions(
	req *tripv1.WatchTripPositionsRequest,
	stream tripv1.TripService_WatchTripPositionsServer,
) error {
	if h.streams == nil || h.trips == nil {
		return status.Error(codes.Unavailable, "position streaming is unavailable")
	}
	tripID, err := grpcconvert.ParseUUID(req.GetTripId(), "trip_id")
	if err != nil {
		return err
	}
	subscription, err := h.streams.Subscribe(tripID)
	if errors.Is(err, positionstream.ErrClosed) {
		return status.Error(codes.Unavailable, "position streaming is shutting down")
	}
	if err != nil {
		return status.Error(codes.Internal, "failed to subscribe to trip positions")
	}
	defer subscription.Close()

	tripState, err := h.trips.Get(stream.Context(), tripID)
	if err != nil {
		return grpcdomainerror.Status(err)
	}
	if tripState.Status != trip.StatusActive {
		return grpcdomainerror.Status(trip.ErrTripCompleted)
	}

	sendErr := make(chan error, 1)
	go func() {
		for position := range subscription.Positions() {
			if err := stream.Send(grpcconvert.Position(position)); err != nil {
				sendErr <- err
				return
			}
		}
		sendErr <- nil
	}()

	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-subscription.Done():
			return nil
		case err := <-sendErr:
			if err != nil {
				return err
			}
			return nil
		}
	}
}
