//go:generate go tool mockgen -source ${GOFILE} -destination cache_mocks_test.go -package ${GOPACKAGE}

package cache

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/domain/trip"
)

type Config struct {
	TTL        time.Duration
	MaxEntries int
	Shards     int
}

type tripLoader interface {
	GetByID(ctx context.Context, id uuid.UUID) (trip.Trip, error)
}

type metrics interface {
	request(context.Context, string)
	eviction(context.Context, string)
}

type entry struct {
	trip      trip.Trip
	expiresAt time.Time
	element   *list.Element
}

type loadCall struct {
	done        chan struct{}
	trip        trip.Trip
	err         error
	invalidated bool
}

type shard struct {
	mu       sync.Mutex
	entries  map[uuid.UUID]*entry
	lru      *list.List
	calls    map[uuid.UUID]*loadCall
	capacity int
}

type Cache struct {
	loader          tripLoader
	shards          []shard
	ttl             time.Duration
	cleanupInterval time.Duration
	now             func() time.Time
	metrics         metrics

	lifecycleMu sync.Mutex
	started     bool
	closed      bool
	cancel      context.CancelFunc
	cleanerDone chan struct{}
}

func New(loader tripLoader, cfg Config) (*Cache, error) {
	cache, err := newCache(loader, cfg, nil, time.Now)
	if err != nil {
		return nil, err
	}
	instruments, err := newMetrics(cache.size)
	if err != nil {
		return nil, err
	}
	cache.metrics = instruments
	return cache, nil
}

func newCache(loader tripLoader, cfg Config, instruments metrics, now func() time.Time) (*Cache, error) {
	if loader == nil {
		return nil, errors.New("trip cache loader is required")
	}
	if cfg.TTL <= 0 {
		return nil, errors.New("trip cache TTL must be positive")
	}
	if cfg.Shards <= 0 {
		return nil, errors.New("trip cache shard count must be positive")
	}
	if cfg.MaxEntries < cfg.Shards {
		return nil, errors.New("trip cache max entries must be at least the shard count")
	}
	if now == nil {
		return nil, errors.New("trip cache clock is required")
	}
	if instruments == nil {
		instruments = noopMetrics{}
	}

	cache := &Cache{
		loader:          loader,
		shards:          make([]shard, cfg.Shards),
		ttl:             cfg.TTL,
		cleanupInterval: cfg.TTL / 2,
		now:             now,
		metrics:         instruments,
		cleanerDone:     make(chan struct{}),
	}
	if cache.cleanupInterval <= 0 {
		cache.cleanupInterval = cfg.TTL
	}
	if cache.cleanupInterval > time.Minute {
		cache.cleanupInterval = time.Minute
	}
	for i := range cache.shards {
		capacity := cfg.MaxEntries / cfg.Shards
		if i < cfg.MaxEntries%cfg.Shards {
			capacity++
		}
		cache.shards[i] = shard{
			entries:  make(map[uuid.UUID]*entry),
			lru:      list.New(),
			calls:    make(map[uuid.UUID]*loadCall),
			capacity: capacity,
		}
	}
	return cache, nil
}
