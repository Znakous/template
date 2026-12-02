package grpc

import (
	"context"

	googlegrpc "google.golang.org/grpc"

	"github.com/Znakous/template/internal/generated/trip/v1"
	positiongrpc "github.com/Znakous/template/internal/grpc/positions"
	creategrpc "github.com/Znakous/template/internal/grpc/trip/create"
	finishgrpc "github.com/Znakous/template/internal/grpc/trip/finish"
	getgrpc "github.com/Znakous/template/internal/grpc/trip/get"
)

type Server struct {
	tripv1.UnimplementedTripServiceServer

	create    *creategrpc.Handler
	get       *getgrpc.Handler
	finish    *finishgrpc.Handler
	positions *positiongrpc.Handler
}

func NewServer(
	create *creategrpc.Handler,
	get *getgrpc.Handler,
	finish *finishgrpc.Handler,
	positions *positiongrpc.Handler,
) *Server {
	return &Server{
		create:    create,
		get:       get,
		finish:    finish,
		positions: positions,
	}
}

func NewRPCServer(
	create *creategrpc.Handler,
	get *getgrpc.Handler,
	finish *finishgrpc.Handler,
	positions *positiongrpc.Handler,
) *googlegrpc.Server {
	server := googlegrpc.NewServer()
	tripv1.RegisterTripServiceServer(server, NewServer(create, get, finish, positions))
	return server
}

func (s *Server) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.create.CreateTrip(ctx, req)
}

func (s *Server) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.get.GetTrip(ctx, req)
}

func (s *Server) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.finish.FinishTrip(ctx, req)
}

func (s *Server) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.positions.AddPosition(ctx, req)
}

func (s *Server) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return s.positions.ListPositions(ctx, req)
}
