package positions_test

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Znakous/template/internal/domain/trip"
	tripv1 "github.com/Znakous/template/internal/generated/trip/v1"
	grpcpositions "github.com/Znakous/template/internal/grpc/positions"
	"github.com/Znakous/template/internal/model"
	"github.com/Znakous/template/internal/positionstream"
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
	got, err := grpcpositions.New(usecase, canceller, nil, nil).AddPosition(context.Background(), validPositionRequest(tripID))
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
		{&tripv1.AddPositionRequest{TripId: tripID.String(), Coordinates: &tripv1.Coordinates{Latitude: math.NaN(), Longitude: 37}}, nil, codes.InvalidArgument},
		{validPositionRequest(tripID), trip.ErrTripNotFound, codes.NotFound},
		{validPositionRequest(tripID), errors.New("db failed"), codes.Internal},
	}
	for _, tt := range tests {
		ctrl := gomock.NewController(t)
		usecase := NewMockusecase(ctrl)
		if tt.err != nil {
			usecase.EXPECT().Save(gomock.Any(), gomock.Any()).Return(model.TripPosition{}, tt.err)
		}
		_, err := grpcpositions.New(usecase, nil, nil, nil).AddPosition(context.Background(), tt.req)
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
	got, err := grpcpositions.New(usecase, nil, nil, nil).ListPositions(context.Background(), req)
	if err != nil || len(got.GetPositions()) != 1 {
		t.Fatalf("ListPositions() = %v, %v", got, err)
	}
}

func TestListPositionsErrorCodes(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := NewMockusecase(ctrl)
	_, err := grpcpositions.New(mock, nil, nil, nil).ListPositions(context.Background(), &tripv1.ListPositionsRequest{TripId: "bad"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid UUID code = %v", status.Code(err))
	}
	for _, req := range []*tripv1.ListPositionsRequest{
		{TripId: uuid.NewString(), From: &timestamppb.Timestamp{Seconds: 0, Nanos: 1_000_000_000}},
		{TripId: uuid.NewString(), To: &timestamppb.Timestamp{Seconds: 0, Nanos: 1_000_000_000}},
	} {
		_, err := grpcpositions.New(mock, nil, nil, nil).ListPositions(context.Background(), req)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("invalid range timestamp code = %v, want %v", status.Code(err), codes.InvalidArgument)
		}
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
		_, err := grpcpositions.New(mock, nil, nil, nil).ListPositions(context.Background(), &tripv1.ListPositionsRequest{TripId: uuid.NewString()})
		if status.Code(err) != tt.code {
			t.Fatalf("code = %v, want %v", status.Code(err), tt.code)
		}
	}
}

func TestWatchTripPositionsStreamsSavedPositions(t *testing.T) {
	ctrl := gomock.NewController(t)
	tripID := uuid.New()
	hub := positionstream.New()
	trips := NewMocktripReader(ctrl)
	validated := make(chan struct{})
	trips.EXPECT().Get(gomock.Any(), tripID).
		DoAndReturn(func(context.Context, uuid.UUID) (trip.Trip, error) {
			close(validated)
			return trip.Trip{ID: tripID, Status: trip.StatusActive}, nil
		})
	handler := grpcpositions.New(NewMockusecase(ctrl), nil, hub, trips)
	stream := newWatchStream(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- handler.WatchTripPositions(&tripv1.WatchTripPositionsRequest{TripId: tripID.String()}, stream)
	}()

	select {
	case <-validated:
	case <-time.After(3 * time.Second):
		t.Fatal("watch handler did not validate the trip")
	}
	position := model.TripPosition{ID: 1, TripID: tripID, Latitude: 55, Longitude: 37, RecordedAt: time.Now().UTC()}
	hub.Publish(position)
	select {
	case got := <-stream.sent:
		if got.GetId() != position.ID || got.GetTripId() != tripID.String() {
			t.Fatalf("streamed position = %+v", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("position was not streamed")
	}
	hub.Finish(tripID)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("WatchTripPositions() error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("watch stream did not close when trip finished")
	}
}

func TestWatchTripPositionsRejectsCompletedTrip(t *testing.T) {
	ctrl := gomock.NewController(t)
	tripID := uuid.New()
	trips := NewMocktripReader(ctrl)
	trips.EXPECT().Get(gomock.Any(), tripID).Return(trip.Trip{ID: tripID, Status: trip.StatusCompleted}, nil)
	handler := grpcpositions.New(NewMockusecase(ctrl), nil, positionstream.New(), trips)
	err := handler.WatchTripPositions(
		&tripv1.WatchTripPositionsRequest{TripId: tripID.String()},
		newWatchStream(context.Background()),
	)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("status code = %v, want %v", status.Code(err), codes.FailedPrecondition)
	}
}

func TestWatchTripPositionsStopsWhenClientDisconnects(t *testing.T) {
	ctrl := gomock.NewController(t)
	tripID := uuid.New()
	hub := positionstream.New()
	trips := NewMocktripReader(ctrl)
	validated := make(chan struct{})
	trips.EXPECT().Get(gomock.Any(), tripID).DoAndReturn(
		func(context.Context, uuid.UUID) (trip.Trip, error) {
			close(validated)
			return trip.Trip{ID: tripID, Status: trip.StatusActive}, nil
		},
	)
	handler := grpcpositions.New(NewMockusecase(ctrl), nil, hub, trips)
	ctx, cancel := context.WithCancel(context.Background())
	stream := newWatchStream(ctx)
	done := make(chan error, 1)
	go func() {
		done <- handler.WatchTripPositions(&tripv1.WatchTripPositionsRequest{TripId: tripID.String()}, stream)
	}()

	select {
	case <-validated:
	case <-time.After(3 * time.Second):
		t.Fatal("watch handler did not validate the trip")
	}
	hub.Publish(model.TripPosition{TripID: tripID})
	select {
	case <-stream.sent:
	case <-time.After(3 * time.Second):
		t.Fatal("position was not streamed")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("WatchTripPositions() error = %v, want context.Canceled", err)
	}
	goleak.VerifyNone(t)
}

func TestWatchTripPositionsUnblocksSendWhenSubscriptionCloses(t *testing.T) {
	ctrl := gomock.NewController(t)
	tripID := uuid.New()
	hub := positionstream.New()
	trips := NewMocktripReader(ctrl)
	validated := make(chan struct{})
	trips.EXPECT().Get(gomock.Any(), tripID).DoAndReturn(
		func(context.Context, uuid.UUID) (trip.Trip, error) {
			close(validated)
			return trip.Trip{ID: tripID, Status: trip.StatusActive}, nil
		},
	)
	handler := grpcpositions.New(NewMockusecase(ctrl), nil, hub, trips)
	service := &blockingSendService{
		handler:     handler,
		sendStarted: make(chan struct{}),
		sendStopped: make(chan struct{}),
	}
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	tripv1.RegisterTripServiceServer(server, service)
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Serve(listener) }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return listener.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := tripv1.NewTripServiceClient(conn).WatchTripPositions(
		ctx,
		&tripv1.WatchTripPositionsRequest{TripId: tripID.String()},
	)
	if err != nil {
		t.Fatal(err)
	}

	select {
	case <-validated:
	case <-ctx.Done():
		t.Fatal("watch handler did not validate the trip")
	}
	hub.Publish(model.TripPosition{TripID: tripID, ID: 1})
	select {
	case <-service.sendStarted:
	case <-ctx.Done():
		t.Fatal("server did not start sending the position")
	}

	hub.Finish(tripID)
	if _, err := stream.Recv(); err != io.EOF {
		t.Fatalf("stream.Recv() error = %v, want io.EOF", err)
	}
	select {
	case <-service.sendStopped:
	case <-ctx.Done():
		t.Fatal("blocked Send() was not interrupted when the RPC ended")
	}

	if err := conn.Close(); err != nil {
		t.Errorf("close client connection: %v", err)
	}
	server.Stop()
	if err := <-serverDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		t.Fatalf("gRPC server Serve() error = %v, want nil or %v", err, grpc.ErrServerStopped)
	}
	goleak.VerifyNone(t)
}

type blockingSendService struct {
	tripv1.UnimplementedTripServiceServer
	handler     *grpcpositions.Handler
	sendStarted chan struct{}
	sendStopped chan struct{}
}

func (s *blockingSendService) WatchTripPositions(
	req *tripv1.WatchTripPositionsRequest,
	stream grpc.ServerStreamingServer[tripv1.Position],
) error {
	return s.handler.WatchTripPositions(req, &blockingSendStream{
		TripService_WatchTripPositionsServer: stream,
		sendStarted:                          s.sendStarted,
		sendStopped:                          s.sendStopped,
	})
}

type blockingSendStream struct {
	tripv1.TripService_WatchTripPositionsServer
	sendStarted chan struct{}
	sendStopped chan struct{}
}

func (s *blockingSendStream) Send(*tripv1.Position) error {
	close(s.sendStarted)
	<-s.Context().Done()
	close(s.sendStopped)
	return s.Context().Err()
}

type watchStream struct {
	ctx  context.Context
	sent chan *tripv1.Position
}

func newWatchStream(ctx context.Context) *watchStream {
	return &watchStream{ctx: ctx, sent: make(chan *tripv1.Position, 1)}
}

func (s *watchStream) Send(position *tripv1.Position) error {
	s.sent <- position
	return nil
}

func (s *watchStream) SetHeader(metadata.MD) error  { return nil }
func (s *watchStream) SendHeader(metadata.MD) error { return nil }
func (s *watchStream) SetTrailer(metadata.MD)       {}
func (s *watchStream) Context() context.Context     { return s.ctx }
func (s *watchStream) SendMsg(any) error            { return nil }
func (s *watchStream) RecvMsg(any) error            { return nil }
