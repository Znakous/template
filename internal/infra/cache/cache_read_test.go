package cache

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/Znakous/template/internal/domain/trip"
)

func TestCacheHitMissAndInvalidation(t *testing.T) {
	ctrl := gomock.NewController(t)
	loader := NewMocktripLoader(ctrl)
	cacheMetrics := NewMockmetrics(ctrl)
	id := uuid.New()
	finishedAt := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	requestResults := make(map[string]int)
	loader.EXPECT().GetByID(gomock.Any(), id).
		Return(trip.Trip{ID: id, Status: trip.StatusActive, FinishedAt: &finishedAt}, nil).
		Times(2)
	cacheMetrics.EXPECT().request(gomock.Any(), gomock.Any()).Do(func(_ context.Context, result string) {
		requestResults[result]++
	}).Times(4)
	cache := newTestCache(t, loader, Config{TTL: time.Minute, MaxEntries: 4, Shards: 2}, cacheMetrics, time.Now)

	first, err := cache.GetByID(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	second, err := cache.GetByID(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	*second.FinishedAt = finishedAt.Add(time.Hour)
	third, err := cache.GetByID(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if !third.FinishedAt.Equal(finishedAt) {
		t.Fatalf("cached FinishedAt = %v, want defensive copy of %v", *third.FinishedAt, finishedAt)
	}
	if first.ID != id {
		t.Fatalf("first ID = %s, want %s", first.ID, id)
	}
	cache.Invalidate(id)
	if _, err := cache.GetByID(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if requestResults["miss"] != 2 || requestResults["hit"] != 2 {
		t.Fatalf("cache request metrics = %v, want 2 misses and 2 hits", requestResults)
	}
	if got := cache.size(); got != 1 {
		t.Fatalf("cache size = %d, want 1", got)
	}
}

func TestCacheCoalescesOneHundredConcurrentMisses(t *testing.T) {
	defer goleak.VerifyNone(t)
	const concurrentRequests = 100
	id := uuid.New()
	enteredLoader := make(chan struct{})
	releaseLoader := make(chan struct{})
	ctrl := gomock.NewController(t)
	loader := NewMocktripLoader(ctrl)
	metrics := NewMockmetrics(ctrl)
	loader.EXPECT().GetByID(gomock.Any(), id).DoAndReturn(func(context.Context, uuid.UUID) (trip.Trip, error) {
		close(enteredLoader)
		<-releaseLoader
		return trip.Trip{ID: id}, nil
	}).Times(1)
	requests := make(chan struct{}, concurrentRequests)
	metrics.EXPECT().request(gomock.Any(), "miss").Do(func(context.Context, string) {
		requests <- struct{}{}
	}).Times(concurrentRequests)
	cache := newTestCache(t, loader, Config{TTL: time.Minute, MaxEntries: 1, Shards: 1}, metrics, time.Now)

	start := make(chan struct{})
	results := make(chan error, concurrentRequests)
	var ready sync.WaitGroup
	var completed sync.WaitGroup
	ready.Add(concurrentRequests)
	completed.Add(concurrentRequests)
	for range concurrentRequests {
		go func() {
			defer completed.Done()
			ready.Done()
			<-start
			value, err := cache.GetByID(context.Background(), id)
			if err == nil && value.ID != id {
				err = errors.New("cache returned the wrong trip")
			}
			results <- err
		}()
	}
	ready.Wait()
	close(start)
	select {
	case <-enteredLoader:
	case <-time.After(time.Second):
		close(releaseLoader)
		t.Fatal("repository load did not start")
	}
	for range concurrentRequests {
		select {
		case <-requests:
		case <-time.After(time.Second):
			close(releaseLoader)
			t.Fatal("not all concurrent requests reached the cache")
		}
	}
	close(releaseLoader)
	completed.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
}
