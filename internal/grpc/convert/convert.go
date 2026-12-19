package convert

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Znakous/template/internal/domain/trip"
	tripv1 "github.com/Znakous/template/internal/generated/trip/v1"
	grpcdomainerror "github.com/Znakous/template/internal/grpc/domainerror"
	"github.com/Znakous/template/internal/model"
	createuc "github.com/Znakous/template/internal/usecase/trip/create"
)

func ParseUUID(value, field string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil {
		return uuid.Nil, grpcdomainerror.Status(&trip.ValidationError{Field: field, Message: "must be a valid UUID"})
	}
	return id, nil
}

func Trip(t trip.Trip) *tripv1.Trip {
	status := tripv1.TripStatus_TRIP_STATUS_ACTIVE
	if t.Status == trip.StatusCompleted {
		status = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	}
	return &tripv1.Trip{
		Id:             t.ID.String(),
		UserId:         t.UserID.String(),
		DriverId:       t.DriverID.String(),
		StartPoint:     &tripv1.Coordinates{Latitude: t.StartLatitude, Longitude: t.StartLongitude},
		EndPoint:       &tripv1.Coordinates{Latitude: t.EndLatitude, Longitude: t.EndLongitude},
		Price:          t.Price,
		Status:         status,
		StartedAt:      timestamppb.New(t.StartedAt),
		LastPositionAt: TimestampOrNil(t.LastPositionAt),
		FinishedAt:     TimestampOrNil(t.FinishedAt),
	}
}

func CreateTripInput(req *tripv1.CreateTripRequest, userID, driverID uuid.UUID) createuc.Input {
	return createuc.Input{
		UserID:         userID,
		DriverID:       driverID,
		StartLatitude:  req.GetStartPoint().GetLatitude(),
		StartLongitude: req.GetStartPoint().GetLongitude(),
		EndLatitude:    req.GetEndPoint().GetLatitude(),
		EndLongitude:   req.GetEndPoint().GetLongitude(),
		Price:          req.GetPrice(),
	}
}

func Position(position model.TripPosition) *tripv1.Position {
	return &tripv1.Position{
		Id:          position.ID,
		TripId:      position.TripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: position.Latitude, Longitude: position.Longitude},
		RecordedAt:  timestamppb.New(position.RecordedAt),
	}
}

func AddPositionInput(req *tripv1.AddPositionRequest, tripID uuid.UUID) model.TripPosition {
	recordedAt := time.Now().UTC()
	if req.GetRecordedAt() != nil {
		recordedAt = req.GetRecordedAt().AsTime()
	}
	return model.TripPosition{
		TripID:     tripID,
		Latitude:   req.GetCoordinates().GetLatitude(),
		Longitude:  req.GetCoordinates().GetLongitude(),
		RecordedAt: recordedAt,
	}
}

func TimestampOrNil(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}
