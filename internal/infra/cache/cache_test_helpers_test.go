package cache

import (
	"testing"
	"time"
)

func newTestCache(t *testing.T, loader tripLoader, cfg Config, metrics metrics, now func() time.Time) *Cache {
	t.Helper()
	cache, err := newCache(loader, cfg, metrics, now)
	if err != nil {
		t.Fatal(err)
	}
	return cache
}
