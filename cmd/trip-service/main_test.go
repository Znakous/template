package main

import (
	"context"
	"errors"
	"testing"
)

func TestWaitForShutdownOnBackgroundServiceExit(t *testing.T) {
	backgroundDone := make(chan struct{})
	close(backgroundDone)

	trigger, err := waitForShutdown(context.Background(), backgroundDone, make(chan error))
	if err != nil {
		t.Fatalf("waitForShutdown() error = %v, want nil", err)
	}
	if trigger != shutdownByBackground {
		t.Fatalf("shutdown trigger = %v, want background service exit", trigger)
	}
}

func TestWaitForShutdownOnServerError(t *testing.T) {
	serverErr := errors.New("HTTP listener failed")
	serverErrors := make(chan error, 1)
	serverErrors <- serverErr

	trigger, err := waitForShutdown(context.Background(), make(chan struct{}), serverErrors)
	if trigger != shutdownByServer || !errors.Is(err, serverErr) {
		t.Fatalf("waitForShutdown() = (%v, %v), want server error %v", trigger, err, serverErr)
	}
}
