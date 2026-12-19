package get

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Znakous/template/internal/domain/trip"
	tripv1 "github.com/Znakous/template/internal/generated/trip/v1"
)

func TestGetTripSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	domainTrip := trip.Trip{ID: uuid.New(), Status: trip.StatusActive}
	mock := NewMocktripsUsecase(ctrl)
	mock.EXPECT().Get(gomock.Any(), domainTrip.ID).Return(domainTrip, nil)
	got, err := New(mock).GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: domainTrip.ID.String()})
	if err != nil || got.GetId() != domainTrip.ID.String() {
		t.Fatalf("GetTrip() = %v, %v", got, err)
	}
}

func TestGetTripErrorCodes(t *testing.T) {
	tests := []struct {
		err  error
		code codes.Code
	}{
		{&trip.ValidationError{Field: "trip_id", Message: "invalid"}, codes.InvalidArgument},
		{trip.ErrTripNotFound, codes.NotFound},
		{errors.New("db failed"), codes.Internal},
	}
	for _, tt := range tests {
		ctrl := gomock.NewController(t)
		mock := NewMocktripsUsecase(ctrl)
		mock.EXPECT().Get(gomock.Any(), gomock.Any()).Return(trip.Trip{}, tt.err)
		_, err := New(mock).GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: uuid.NewString()})
		if status.Code(err) != tt.code {
			t.Fatalf("code = %v, want %v", status.Code(err), tt.code)
		}
	}

	ctrl := gomock.NewController(t)
	mock := NewMocktripsUsecase(ctrl)
	_, err := New(mock).GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: "bad"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid UUID code = %v", status.Code(err))
	}
}
