package cache

import (
	"context"
	"hash/fnv"
	"time"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/domain/trip"
)

func (c *Cache) insertLocked(ctx context.Context, s *shard, id uuid.UUID, value trip.Trip, now time.Time) {
	c.removeExpiredLocked(ctx, s, now)
	if _, exists := s.entries[id]; exists {
		c.removeEntryLocked(s, id)
	}
	for len(s.entries) >= s.capacity {
		oldest := s.lru.Back()
		if oldest == nil {
			break
		}
		oldestID := oldest.Value.(uuid.UUID)
		c.removeEntryLocked(s, oldestID)
		c.metrics.eviction(ctx, "size")
	}
	element := s.lru.PushFront(id)
	s.entries[id] = &entry{
		trip:      cloneTrip(value),
		expiresAt: now.Add(c.ttl),
		element:   element,
	}
}

func (c *Cache) removeExpiredLocked(ctx context.Context, s *shard, now time.Time) {
	for element := s.lru.Back(); element != nil; {
		previous := element.Prev()
		id := element.Value.(uuid.UUID)
		if cached := s.entries[id]; cached != nil && !now.Before(cached.expiresAt) {
			c.removeEntryLocked(s, id)
			c.metrics.eviction(ctx, "ttl")
		}
		element = previous
	}
}

func (c *Cache) removeEntryLocked(s *shard, id uuid.UUID) {
	cached := s.entries[id]
	if cached == nil {
		return
	}
	delete(s.entries, id)
	s.lru.Remove(cached.element)
}

func (c *Cache) shardFor(id uuid.UUID) *shard {
	hash := fnv.New64a()
	_, _ = hash.Write(id[:])
	return &c.shards[hash.Sum64()%uint64(len(c.shards))]
}

func cloneTrip(value trip.Trip) trip.Trip {
	if value.FinishedAt != nil {
		finishedAt := *value.FinishedAt
		value.FinishedAt = &finishedAt
	}
	if value.LastPositionAt != nil {
		lastPositionAt := *value.LastPositionAt
		value.LastPositionAt = &lastPositionAt
	}
	return value
}

type noopMetrics struct{}

func (noopMetrics) request(context.Context, string)  {}
func (noopMetrics) eviction(context.Context, string) {}
