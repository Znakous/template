package convert

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Znakous/template/internal/domain/trip"
	tripv1 "github.com/Znakous/template/internal/generated/trip/v1"
	"github.com/Znakous/template/internal/model"
)

func TestParseUUID(t *testing.T) {
	want := uuid.New()
	got, err := ParseUUID(want.String(), "trip_id")
	if err != nil || got != want {
		t.Fatalf("ParseUUID() = %v, %v", got, err)
	}
	if _, err := ParseUUID("bad", "trip_id"); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid UUID code = %v", status.Code(err))
	}
}

func TestTripConversion(t *testing.T) {
	started := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	finished := started.Add(time.Hour)
	lastPosition := started.Add(time.Minute)
	domain := trip.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(),
		StartLatitude: 59.9, StartLongitude: 30.3,
		EndLatitude: 59.8, EndLongitude: 30.4,
		Price: 1450, Status: trip.StatusCompleted, StartedAt: started,
		FinishedAt: &finished, LastPositionAt: &lastPosition,
	}

	proto := Trip(domain)
	if proto.GetId() != domain.ID.String() || proto.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED ||
		proto.GetStartedAt().AsTime() != started || proto.GetFinishedAt().AsTime() != finished ||
		proto.GetLastPositionAt().AsTime() != lastPosition {
		t.Fatalf("unexpected proto trip: %+v", proto)
	}
}

func TestTripConversionOptionalTimesAndNil(t *testing.T) {
	domain := trip.Trip{ID: uuid.New(), Status: trip.StatusActive, StartedAt: time.Time{}}
	proto := Trip(domain)
	if proto.GetFinishedAt() != nil || proto.GetLastPositionAt() != nil {
		t.Fatalf("nil optional timestamps converted incorrectly: %+v", proto)
	}
	if proto.GetStartPoint() == nil || proto.GetEndPoint() == nil {
		t.Fatal("coordinates must be present")
	}
	if got := TimestampOrNil(nil); got != nil {
		t.Fatalf("TimestampOrNil(nil) = %v", got)
	}
	zero := time.Time{}
	if got := TimestampOrNil(&zero); got == nil || !got.AsTime().IsZero() {
		t.Fatalf("zero timestamp = %v", got)
	}
}

func TestCreateTripInputConversion(t *testing.T) {
	userID, driverID := uuid.New(), uuid.New()
	req := &tripv1.CreateTripRequest{
		UserId: userID.String(), DriverId: driverID.String(),
		StartPoint: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3},
		EndPoint:   &tripv1.Coordinates{Latitude: 59.8, Longitude: 30.4},
		Price:      1450,
	}
	input := CreateTripInput(req, userID, driverID)
	if input.UserID != userID || input.DriverID != driverID || input.Price != 1450 ||
		input.StartLatitude != 59.9 || input.StartLongitude != 30.3 ||
		input.EndLatitude != 59.8 || input.EndLongitude != 30.4 {
		t.Fatalf("unexpected create input: %+v", input)
	}

	position := model.TripPosition{
		ID: 7, TripID: uuid.New(), Latitude: 55, Longitude: 37,
		RecordedAt: time.Unix(100, 0).UTC(),
	}
	protoPosition := Position(position)
	if protoPosition.GetTripId() != position.TripID.String() ||
		protoPosition.GetRecordedAt().AsTime() != position.RecordedAt {
		t.Fatalf("unexpected position: %+v", protoPosition)
	}
}

func TestAddPositionInputConversion(t *testing.T) {
	tripID := uuid.New()
	recordedAt := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	req := &tripv1.AddPositionRequest{
		TripId:      tripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3},
		RecordedAt:  timestamppb.New(recordedAt),
	}
	got := AddPositionInput(req, tripID)
	if got.TripID != tripID || got.Latitude != 59.9 || got.Longitude != 30.3 ||
		!got.RecordedAt.Equal(recordedAt) {
		t.Fatalf("AddPositionInput() = %+v", got)
	}

	zero := timestamppb.New(time.Time{})
	got = AddPositionInput(&tripv1.AddPositionRequest{
		Coordinates: &tripv1.Coordinates{},
		RecordedAt:  zero,
	}, tripID)
	if !got.RecordedAt.IsZero() {
		t.Fatalf("zero timestamp converted to %v", got.RecordedAt)
	}

	before := time.Now().UTC()
	got = AddPositionInput(&tripv1.AddPositionRequest{
		Coordinates: &tripv1.Coordinates{},
	}, tripID)
	after := time.Now().UTC()
	if got.RecordedAt.Before(before) || got.RecordedAt.After(after) {
		t.Fatalf("nil timestamp default = %v, want between %v and %v", got.RecordedAt, before, after)
	}
}

func TestTimestampOrNil(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	got := TimestampOrNil(&at)
	if got == nil || got.AsTime().Unix() != at.Unix() {
		t.Fatalf("got %v", got)
	}
	if timestamppb.New(at).AsTime().Unix() != at.Unix() {
		t.Fatal("timestamp conversion failed")
	}
}
