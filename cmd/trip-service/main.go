package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	googlegrpc "google.golang.org/grpc"

	"github.com/Znakous/template/internal/config"
	"github.com/Znakous/template/internal/container"
)

func main() {
	os.Exit(runMain())
}

func runMain() int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx); err != nil {
		_, err := fmt.Fprintf(os.Stderr, "trip service stopped with an error: %v\n", err)
		if err != nil {
			return 1
		}
		return 1
	}
	return 0
}

func run(ctx context.Context) error {
	appCtx, cancelAppCtx := context.WithCancel(ctx)
	defer cancelAppCtx()

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	app, err := container.New(appCtx, cfg)
	if err != nil {
		return err
	}
	defer app.Close()

	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           app.Handler,
		ReadTimeout:       cfg.HTTPReadTimeout,
		ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
	}

	grpcListener, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen for gRPC: %w", err)
	}

	serverErrors := make(chan error, 2)
	go func() {
		serverErrors <- server.ListenAndServe()
	}()
	go func() {
		serverErrors <- app.GRPCServer.Serve(grpcListener)
	}()
	app.Logger.Info("trip service started", "addr", cfg.HTTPAddr)
	app.Logger.Info("gRPC trip service started", "addr", cfg.GRPCAddr)

	trigger, serveErr := waitForShutdown(appCtx, app.BackgroundDone(), serverErrors)
	switch trigger {
	case shutdownByContext, shutdownByBackground:
		return shutdown(server, app.GRPCServer, app)
	case shutdownByServer:
		shutdownErr := shutdown(server, app.GRPCServer, app)
		if !errors.Is(serveErr, http.ErrServerClosed) && !errors.Is(serveErr, googlegrpc.ErrServerStopped) {
			return errors.Join(fmt.Errorf("serve: %w", serveErr), shutdownErr)
		}
		return shutdownErr
	default:
		return errors.New("unknown shutdown trigger")
	}
}

type shutdownTrigger uint8

const (
	shutdownByContext shutdownTrigger = iota
	shutdownByBackground
	shutdownByServer
)

func waitForShutdown(
	ctx context.Context,
	backgroundDone <-chan struct{},
	serverErrors <-chan error,
) (shutdownTrigger, error) {
	select {
	case <-ctx.Done():
		return shutdownByContext, nil
	case <-backgroundDone:
		return shutdownByBackground, nil
	case err := <-serverErrors:
		return shutdownByServer, err
	}
}

func shutdown(server *http.Server, grpcServer *googlegrpc.Server, app *container.Container) error {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), app.ShutdownTimeout)
	defer cancel()

	var shutdownErrors []error
	if err := server.Shutdown(shutdownCtx); err != nil {
		app.Logger.Error("graceful shutdown failed; closing active HTTP connections", "error", err)
		shutdownErrors = append(shutdownErrors, fmt.Errorf("graceful HTTP shutdown: %w", err))
		if closeErr := server.Close(); closeErr != nil {
			shutdownErrors = append(shutdownErrors, fmt.Errorf("force close HTTP server: %w", closeErr))
		}
	}

	if err := app.StopStreams(shutdownCtx); err != nil {
		shutdownErrors = append(shutdownErrors, fmt.Errorf("stop WebSocket connections: %w", err))
	}
	grpcStopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(grpcStopped)
	}()
	select {
	case <-grpcStopped:
	case <-shutdownCtx.Done():
		app.Logger.Error("graceful gRPC shutdown failed; stopping active connections", "error", shutdownCtx.Err())
		grpcServer.Stop()
		<-grpcStopped
		shutdownErrors = append(shutdownErrors, fmt.Errorf("graceful gRPC shutdown: %w", shutdownCtx.Err()))
	}

	if err := app.StopBackground(shutdownCtx); err != nil {
		shutdownErrors = append(shutdownErrors, fmt.Errorf("stop background workers: %w", err))
	}
	if len(shutdownErrors) > 0 {
		return errors.Join(shutdownErrors...)
	}
	app.Logger.Info("trip service stopped gracefully")
	return nil
}
