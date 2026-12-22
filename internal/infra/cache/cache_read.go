package cache

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/domain/trip"
)

func (c *Cache) GetByID(ctx context.Context, id uuid.UUID) (trip.Trip, error) {
	if ctx == nil {
		return trip.Trip{}, errors.New("trip cache context is required")
	}
	if err := ctx.Err(); err != nil {
		c.metrics.request(ctx, "miss")
		return trip.Trip{}, err
	}

	for {
		value, err, retry := c.getByID(ctx, id)
		if !retry {
			return value, err
		}
	}
}

func (c *Cache) getByID(ctx context.Context, id uuid.UUID) (trip.Trip, error, bool) {
	s := c.shardFor(id)
	now := c.now()
	s.mu.Lock()
	if cached, ok := s.entries[id]; ok {
		if now.Before(cached.expiresAt) {
			s.lru.MoveToFront(cached.element)
			result := cloneTrip(cached.trip)
			s.mu.Unlock()
			c.metrics.request(ctx, "hit")
			return result, nil, false
		}
		c.removeEntryLocked(s, id)
		c.metrics.eviction(ctx, "ttl")
	}

	call, waiting := s.calls[id]
	if !waiting {
		call = &loadCall{done: make(chan struct{})}
		s.calls[id] = call
	}
	s.mu.Unlock()
	c.metrics.request(ctx, "miss")

	if waiting {
		select {
		case <-ctx.Done():
			return trip.Trip{}, fmt.Errorf("wait for trip cache load: %w", ctx.Err()), false
		case <-call.done:
			if call.invalidated {
				return trip.Trip{}, nil, true
			}
			if call.err != nil {
				return trip.Trip{}, call.err, false
			}
			return cloneTrip(call.trip), nil, false
		}
	}

	loaded, err := c.loader.GetByID(ctx, id)
	s.mu.Lock()
	call.trip = cloneTrip(loaded)
	call.err = err
	invalidated := call.invalidated
	if !invalidated && err == nil {
		c.insertLocked(ctx, s, id, loaded, c.now())
	}
	if s.calls[id] == call {
		delete(s.calls, id)
	}
	close(call.done)
	s.mu.Unlock()
	if invalidated {
		return trip.Trip{}, nil, true
	}
	if err != nil {
		return trip.Trip{}, err, false
	}
	return cloneTrip(loaded), nil, false
}
