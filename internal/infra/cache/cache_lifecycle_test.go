package cache

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/Znakous/template/internal/domain/trip"
)

func TestCacheInvalidationPreventsInFlightLoadFromRepopulating(t *testing.T) {
	id := uuid.New()
	enteredFirstLoader := make(chan struct{})
	releaseFirstLoader := make(chan struct{})
	var calls atomic.Int64
	ctrl := gomock.NewController(t)
	loader := NewMocktripLoader(ctrl)
	metrics := NewMockmetrics(ctrl)
	loader.EXPECT().GetByID(gomock.Any(), id).DoAndReturn(func(context.Context, uuid.UUID) (trip.Trip, error) {
		if calls.Add(1) == 1 {
			close(enteredFirstLoader)
			<-releaseFirstLoader
			return trip.Trip{ID: id, Status: trip.StatusActive}, nil
		}
		return trip.Trip{ID: id, Status: trip.StatusCompleted}, nil
	}).Times(2)
	requests := make(chan struct{}, 16)
	metrics.EXPECT().request(gomock.Any(), gomock.Any()).Do(func(context.Context, string) {
		requests <- struct{}{}
	}).AnyTimes()
	cache := newTestCache(t, loader, Config{TTL: time.Minute, MaxEntries: 1, Shards: 1}, metrics, time.Now)

	firstResult := make(chan trip.Trip, 1)
	go func() {
		value, _ := cache.GetByID(context.Background(), id)
		firstResult <- value
	}()
	select {
	case <-enteredFirstLoader:
	case <-time.After(time.Second):
		close(releaseFirstLoader)
		t.Fatal("first repository load did not start")
	}
	<-requests
	waiterResult := make(chan trip.Trip, 1)
	go func() {
		value, _ := cache.GetByID(context.Background(), id)
		waiterResult <- value
	}()
	select {
	case <-requests:
	case <-time.After(time.Second):
		close(releaseFirstLoader)
		t.Fatal("second request did not join the in-flight load")
	}
	cache.Invalidate(id)
	fresh, err := cache.GetByID(context.Background(), id)
	if err != nil {
		close(releaseFirstLoader)
		t.Fatal(err)
	}
	if fresh.Status != trip.StatusCompleted {
		close(releaseFirstLoader)
		t.Fatalf("fresh status = %q, want completed", fresh.Status)
	}
	close(releaseFirstLoader)
	for name, result := range map[string]<-chan trip.Trip{
		"original caller": firstResult,
		"waiting caller":  waiterResult,
	} {
		select {
		case got := <-result:
			if got.Status != trip.StatusCompleted {
				t.Errorf("%s received status %q, want completed", name, got.Status)
			}
		case <-time.After(time.Second):
			t.Errorf("%s did not complete", name)
		}
	}

	cached, err := cache.GetByID(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if cached.Status != trip.StatusCompleted {
		t.Fatalf("cached status after old load completed = %q, want completed", cached.Status)
	}
	if calls.Load() != 2 {
		t.Fatalf("repository calls = %d, want 2", calls.Load())
	}
}

func TestCacheCleanerStopsOnClose(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctrl := gomock.NewController(t)
	loader := NewMocktripLoader(ctrl)
	metrics := NewMockmetrics(ctrl)
	cache := newTestCache(t, loader, Config{TTL: time.Second, MaxEntries: 1, Shards: 1}, metrics, time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	if err := cache.Start(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	cache.Close()
	if err := cache.Start(context.Background()); err == nil {
		t.Fatal("Start() after Close() succeeded, want error")
	}
}
