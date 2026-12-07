package positions_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Znakous/template/internal/domain/trip"
	tripv1 "github.com/Znakous/template/internal/generated/trip/v1"
	grpcpositions "github.com/Znakous/template/internal/grpc/positions"
	"github.com/Znakous/template/internal/model"
)

func validPositionRequest(tripID uuid.UUID) *tripv1.AddPositionRequest {
	return &tripv1.AddPositionRequest{
		TripId:      tripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: 55, Longitude: 37},
		RecordedAt:  timestamppb.New(time.Now().UTC().Add(-time.Minute)),
	}
}

func TestAddPositionSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	tripID := uuid.New()
	canceller := NewMockcanceller(ctrl)
	usecase := NewMockusecase(ctrl)
	saved := model.TripPosition{ID: 1, TripID: tripID, Latitude: 55, Longitude: 37, RecordedAt: time.Now().UTC()}
	usecase.EXPECT().Save(gomock.Any(), gomock.Any()).Return(saved, nil)
	canceller.EXPECT().Cancel(gomock.Any(), tripID)
	got, err := grpcpositions.New(usecase, canceller).AddPosition(context.Background(), validPositionRequest(tripID))
	if err != nil || got.GetTripId() != tripID.String() {
		t.Fatalf("AddPosition() = %v, %v", got, err)
	}
}

func TestAddPositionErrorCodes(t *testing.T) {
	tripID := uuid.New()
	tests := []struct {
		req  *tripv1.AddPositionRequest
		err  error
		code codes.Code
	}{
		{&tripv1.AddPositionRequest{TripId: "bad"}, nil, codes.InvalidArgument},
		{&tripv1.AddPositionRequest{TripId: tripID.String()}, nil, codes.InvalidArgument},
		{&tripv1.AddPositionRequest{TripId: tripID.String(), Coordinates: &tripv1.Coordinates{Latitude: 91, Longitude: 37}}, nil, codes.InvalidArgument},
		{validPositionRequest(tripID), trip.ErrTripNotFound, codes.NotFound},
		{validPositionRequest(tripID), errors.New("db failed"), codes.Internal},
	}
	for _, tt := range tests {
		ctrl := gomock.NewController(t)
		usecase := NewMockusecase(ctrl)
		if tt.err != nil {
			usecase.EXPECT().Save(gomock.Any(), gomock.Any()).Return(model.TripPosition{}, tt.err)
		}
		_, err := grpcpositions.New(usecase, nil).AddPosition(context.Background(), tt.req)
		if status.Code(err) != tt.code {
			t.Fatalf("code = %v, want %v", status.Code(err), tt.code)
		}
	}
}

func TestListPositionsSuccessFilterAndLimit(t *testing.T) {
	ctrl := gomock.NewController(t)
	tripID := uuid.New()
	at := time.Now().UTC()
	list := []model.TripPosition{
		{ID: 1, TripID: tripID, Latitude: 55, Longitude: 37, RecordedAt: at.Add(-time.Minute)},
		{ID: 2, TripID: tripID, Latitude: 56, Longitude: 38, RecordedAt: at},
	}
	usecase := NewMockusecase(ctrl)
	usecase.EXPECT().List(gomock.Any(), tripID).Return(list, nil)
	req := &tripv1.ListPositionsRequest{
		TripId: tripID.String(),
		From:   timestamppb.New(at.Add(-time.Minute)),
		To:     timestamppb.New(at),
		Limit:  1,
	}
	got, err := grpcpositions.New(usecase, nil).ListPositions(context.Background(), req)
	if err != nil || len(got.GetPositions()) != 1 {
		t.Fatalf("ListPositions() = %v, %v", got, err)
	}
}

func TestListPositionsErrorCodes(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := NewMockusecase(ctrl)
	_, err := grpcpositions.New(mock, nil).ListPositions(context.Background(), &tripv1.ListPositionsRequest{TripId: "bad"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid UUID code = %v", status.Code(err))
	}
	for _, tt := range []struct {
		err  error
		code codes.Code
	}{
		{trip.ErrTripNotFound, codes.NotFound},
		{errors.New("db failed"), codes.Internal},
	} {
		ctrl := gomock.NewController(t)
		mock := NewMockusecase(ctrl)
		mock.EXPECT().List(gomock.Any(), gomock.Any()).Return(nil, tt.err)
		_, err := grpcpositions.New(mock, nil).ListPositions(context.Background(), &tripv1.ListPositionsRequest{TripId: uuid.NewString()})
		if status.Code(err) != tt.code {
			t.Fatalf("code = %v, want %v", status.Code(err), tt.code)
		}
	}
}
