package cache

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Znakous/template/internal/domain/trip"
)

func TestCacheExpiresEntriesAndEvictsLeastRecentlyUsed(t *testing.T) {
	ctrl := gomock.NewController(t)
	loader := NewMocktripLoader(ctrl)
	metrics := NewMockmetrics(ctrl)
	now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	firstID, secondID, thirdID := uuid.New(), uuid.New(), uuid.New()
	evictions := make(map[string]int)
	requests := make(map[string]int)
	for _, id := range []uuid.UUID{firstID, secondID, thirdID, secondID} {
		loader.EXPECT().GetByID(gomock.Any(), id).Return(trip.Trip{ID: id}, nil).Times(1)
	}
	metrics.EXPECT().request(gomock.Any(), gomock.Any()).Do(func(_ context.Context, result string) {
		requests[result]++
	}).Times(5)
	metrics.EXPECT().eviction(gomock.Any(), gomock.Any()).Do(func(_ context.Context, reason string) {
		evictions[reason]++
	}).Times(4)
	cache := newTestCache(t, loader, Config{TTL: time.Minute, MaxEntries: 2, Shards: 1}, metrics, func() time.Time {
		return now
	})
	for _, id := range []uuid.UUID{firstID, secondID} {
		if _, err := cache.GetByID(context.Background(), id); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := cache.GetByID(context.Background(), firstID); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.GetByID(context.Background(), thirdID); err != nil {
		t.Fatal(err)
	}
	if got := cache.size(); got != 2 {
		t.Fatalf("cache size after capacity eviction = %d, want 2", got)
	}
	if _, err := cache.GetByID(context.Background(), secondID); err != nil {
		t.Fatal(err)
	}

	now = now.Add(2 * time.Minute)
	cache.removeExpired(context.Background(), now)
	if got := cache.size(); got != 0 {
		t.Fatalf("cache size after TTL cleanup = %d, want 0", got)
	}
	if requests["miss"] != 4 || requests["hit"] != 1 {
		t.Fatalf("cache request metrics = %v, want 4 misses and 1 hit", requests)
	}
	if evictions["size"] != 2 || evictions["ttl"] != 2 {
		t.Fatalf("cache eviction metrics = %v, want 2 size and 2 TTL evictions", evictions)
	}
}
