package cache

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
)

func (c *Cache) Invalidate(id uuid.UUID) {
	s := c.shardFor(id)
	s.mu.Lock()
	if _, ok := s.entries[id]; ok {
		c.removeEntryLocked(s, id)
	}
	if call, ok := s.calls[id]; ok {
		call.invalidated = true
		delete(s.calls, id)
	}
	s.mu.Unlock()
}

func (c *Cache) Start(ctx context.Context) error {
	if ctx == nil {
		return errors.New("trip cache context is required")
	}
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.closed {
		return errors.New("trip cache is closed")
	}
	if c.started {
		return errors.New("trip cache cleaner is already started")
	}
	cleanerCtx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	c.started = true
	go c.runCleaner(cleanerCtx)
	return nil
}

func (c *Cache) Close() {
	c.lifecycleMu.Lock()
	if !c.closed {
		c.closed = true
		if c.cancel != nil {
			c.cancel()
		} else {
			close(c.cleanerDone)
		}
	}
	done := c.cleanerDone
	c.lifecycleMu.Unlock()
	<-done
}

func (c *Cache) runCleaner(ctx context.Context) {
	defer close(c.cleanerDone)
	ticker := time.NewTicker(c.cleanupInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.removeExpired(ctx, c.now())
		}
	}
}

func (c *Cache) removeExpired(ctx context.Context, now time.Time) {
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		for element := s.lru.Back(); element != nil; {
			previous := element.Prev()
			id := element.Value.(uuid.UUID)
			if !now.Before(s.entries[id].expiresAt) {
				c.removeEntryLocked(s, id)
				c.metrics.eviction(ctx, "ttl")
			}
			element = previous
		}
		s.mu.Unlock()
	}
}

func (c *Cache) size() int64 {
	var size int64
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		size += int64(len(s.entries))
		s.mu.Unlock()
	}
	return size
}
