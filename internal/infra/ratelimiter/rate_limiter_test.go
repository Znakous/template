package ratelimiter

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTenRequestsPerSecond(t *testing.T) {
	now := time.Unix(0, 0)
	limiter := NewWithClock(10, 1, func() time.Time { return now })

	if !limiter.Allow() {
		t.Fatal("initial burst token was rejected")
	}

	allowed := 0
	for range 10 {
		now = now.Add(100 * time.Millisecond)
		if limiter.Allow() {
			allowed++
		}
	}
	if allowed != 10 {
		t.Fatalf("allowed %d requests in one second, want 10", allowed)
	}
	if limiter.Allow() {
		t.Fatal("allowed an extra request without another token")
	}
}

// тесты c практики 11-й :)
func TestInitialBurst(t *testing.T) {
	now := time.Unix(0, 0)
	limiter := NewWithClock(2, 3, func() time.Time { return now })

	assertDecisions(t, limiter, []bool{true, true, true, false})
}

func TestCapacityAfterIdle(t *testing.T) {
	now := time.Unix(0, 0)
	limiter := NewWithClock(2, 3, func() time.Time { return now })
	assertDecisions(t, limiter, []bool{true, true, true})

	now = now.Add(time.Hour)
	assertDecisions(t, limiter, []bool{true, true, true, false})
}

func TestOneTokenForConcurrentCalls(t *testing.T) {
	now := time.Unix(0, 0)
	limiter := NewWithClock(2, 1, func() time.Time { return now })
	start := make(chan struct{})

	var allowed atomic.Int32
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if limiter.Allow() {
				allowed.Add(1)
			}
		}()
	}

	close(start)
	wg.Wait()

	if got := allowed.Load(); got != 1 {
		t.Fatalf("with one initial token, allowed %d concurrent calls; want 1", got)
	}
}

func TestFractionalTokensAccumulate(t *testing.T) {
	now := time.Unix(0, 0)
	limiter := NewWithClock(2, 1, func() time.Time { return now })

	if !limiter.Allow() {
		t.Fatal("initial token was rejected")
	}

	now = now.Add(250 * time.Millisecond)
	if limiter.Allow() {
		t.Fatal("half token was enough to allow a call")
	}

	now = now.Add(250 * time.Millisecond)
	if !limiter.Allow() {
		t.Fatal("two half tokens did not accumulate to one token")
	}
}

func TestTokenBucketTimeline(t *testing.T) {
	now := time.Unix(0, 0)
	limiter := NewWithClock(2, 3, func() time.Time { return now })
	advances := []time.Duration{
		0,
		250 * time.Millisecond,
		250 * time.Millisecond,
		2 * time.Second,
		0,
	}
	want := [][]bool{
		{true, true, true, false},
		{false, false, false, false},
		{false, false, false, false},
		{true, false, false, false},
		{true, true, true, false},
	}

	for batch := range want {
		for attempt, expected := range want[batch] {
			if got := limiter.Allow(); got != expected {
				t.Fatalf("batch=%d, attempt=%d: Allow() = %v, want %v",
					batch, attempt+1, got, expected)
			}
		}
		now = now.Add(advances[batch])
	}
}

func TestWaitStopsWhenContextIsCancelled(t *testing.T) {
	limiter := New(1, 1)
	if !limiter.Allow() {
		t.Fatal("initial burst token was rejected")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := limiter.Wait(ctx); err != context.Canceled {
		t.Fatalf("Wait() error = %v, want %v", err, context.Canceled)
	}
}

func TestWaitDoesNotConsumeTokenWhenContextIsCancelled(t *testing.T) {
	limiter := New(1, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := limiter.Wait(ctx); err != context.Canceled {
		t.Fatalf("Wait() error = %v, want %v", err, context.Canceled)
	}
	if !limiter.Allow() {
		t.Fatal("cancelled Wait() consumed the available token")
	}
}

func TestWaitRequiresContext(t *testing.T) {
	limiter := New(1, 1)
	//nolint:staticcheck // This explicitly verifies the nil-context guard.
	err := limiter.Wait(nil)
	if err == nil {
		t.Fatal("Wait(nil) error = nil, want missing-context error")
	}
}

func assertDecisions(t *testing.T, limiter *RateLimiter, want []bool) {
	t.Helper()
	for attempt, expected := range want {
		if got := limiter.Allow(); got != expected {
			t.Fatalf("attempt %d: Allow() = %v, want %v", attempt+1, got, expected)
		}
	}
}
