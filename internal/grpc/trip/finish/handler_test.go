package finish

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

func TestFinishTripSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	domainTrip := trip.Trip{ID: uuid.New(), Status: trip.StatusCompleted}
	mock := NewMocktripsUsecase(ctrl)
	mock.EXPECT().Finish(gomock.Any(), domainTrip.ID).Return(domainTrip, nil)
	got, err := New(mock).FinishTrip(context.Background(), &tripv1.FinishTripRequest{TripId: domainTrip.ID.String()})
	if err != nil || got.GetId() != domainTrip.ID.String() {
		t.Fatalf("FinishTrip() = %v, %v", got, err)
	}
}

func TestFinishTripErrorCodes(t *testing.T) {
	tests := []struct {
		err  error
		code codes.Code
	}{
		{&trip.ValidationError{Field: "trip_id", Message: "invalid"}, codes.InvalidArgument},
		{trip.ErrTripNotFound, codes.NotFound},
		{trip.ErrTripCompleted, codes.FailedPrecondition},
		{errors.New("db failed"), codes.Internal},
	}
	for _, tt := range tests {
		ctrl := gomock.NewController(t)
		mock := NewMocktripsUsecase(ctrl)
		mock.EXPECT().Finish(gomock.Any(), gomock.Any()).Return(trip.Trip{}, tt.err)
		_, err := New(mock).FinishTrip(context.Background(), &tripv1.FinishTripRequest{TripId: uuid.NewString()})
		if status.Code(err) != tt.code {
			t.Fatalf("code = %v, want %v", status.Code(err), tt.code)
		}
	}
	ctrl := gomock.NewController(t)
	mock := NewMocktripsUsecase(ctrl)
	_, err := New(mock).FinishTrip(context.Background(), &tripv1.FinishTripRequest{TripId: "bad"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid UUID code = %v", status.Code(err))
	}
}
