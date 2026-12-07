package create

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
	createuc "github.com/Znakous/template/internal/usecase/trip/create"
)

func validCreateRequest() *tripv1.CreateTripRequest {
	return &tripv1.CreateTripRequest{
		UserId: uuid.NewString(), DriverId: uuid.NewString(),
		StartPoint: &tripv1.Coordinates{Latitude: 55, Longitude: 37},
		EndPoint:   &tripv1.Coordinates{Latitude: 56, Longitude: 38},
		Price:      100,
	}
}

func TestCreateTripSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	domainTrip := trip.Trip{ID: uuid.New(), Status: trip.StatusActive}
	mock := NewMocktripsUsecase(ctrl)
	mock.EXPECT().Create(gomock.Any(), gomock.Any(), (*uuid.UUID)(nil)).
		Return(createuc.Output{Trip: domainTrip}, nil)
	got, err := New(mock).CreateTrip(context.Background(), validCreateRequest())
	if err != nil || got.GetId() != domainTrip.ID.String() {
		t.Fatalf("CreateTrip() = %v, %v", got, err)
	}
}

func TestCreateTripErrorCodes(t *testing.T) {
	tests := []struct {
		name string
		err  error
		code codes.Code
	}{
		{"validation", &trip.ValidationError{Field: "price", Message: "invalid"}, codes.InvalidArgument},
		{"driver busy", trip.ErrDriverBusy, codes.AlreadyExists},
		{"internal", errors.New("db failed"), codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mock := NewMocktripsUsecase(ctrl)
			mock.EXPECT().Create(gomock.Any(), gomock.Any(), (*uuid.UUID)(nil)).Return(createuc.Output{}, tt.err)
			_, err := New(mock).CreateTrip(context.Background(), validCreateRequest())
			if status.Code(err) != tt.code {
				t.Fatalf("code = %v, want %v", status.Code(err), tt.code)
			}
		})
	}
}

func TestCreateTripRequestValidation(t *testing.T) {
	tests := []*tripv1.CreateTripRequest{
		{UserId: "bad", DriverId: uuid.NewString(), StartPoint: &tripv1.Coordinates{}, EndPoint: &tripv1.Coordinates{}},
		{UserId: uuid.NewString(), DriverId: uuid.NewString()},
	}
	for _, req := range tests {
		ctrl := gomock.NewController(t)
		mock := NewMocktripsUsecase(ctrl)
		_, err := New(mock).CreateTrip(context.Background(), req)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("code = %v", status.Code(err))
		}
	}
}
