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
	limiter := newTestLimiter(t, 10, 1, func() time.Time { return now })

	if !limiter.allow(context.Background()) {
		t.Fatal("initial burst token was rejected")
	}

	allowed := 0
	for range 10 {
		now = now.Add(100 * time.Millisecond)
		if limiter.allow(context.Background()) {
			allowed++
		}
	}
	if allowed != 10 {
		t.Fatalf("allowed %d requests in one second, want 10", allowed)
	}
	if limiter.allow(context.Background()) {
		t.Fatal("allowed an extra request without another token")
	}
}

// тесты c практики 11-й :)
func TestInitialBurst(t *testing.T) {
	now := time.Unix(0, 0)
	limiter := newTestLimiter(t, 2, 3, func() time.Time { return now })

	assertDecisions(t, limiter, []bool{true, true, true, false})
}

func TestCapacityAfterIdle(t *testing.T) {
	now := time.Unix(0, 0)
	limiter := newTestLimiter(t, 2, 3, func() time.Time { return now })
	assertDecisions(t, limiter, []bool{true, true, true})

	now = now.Add(time.Hour)
	assertDecisions(t, limiter, []bool{true, true, true, false})
}

func TestOneTokenForConcurrentCalls(t *testing.T) {
	now := time.Unix(0, 0)
	limiter := newTestLimiter(t, 2, 1, func() time.Time { return now })
	start := make(chan struct{})

	var allowed atomic.Int32
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if limiter.allow(context.Background()) {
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
	limiter := newTestLimiter(t, 2, 1, func() time.Time { return now })

	if !limiter.allow(context.Background()) {
		t.Fatal("initial token was rejected")
	}

	now = now.Add(250 * time.Millisecond)
	if limiter.allow(context.Background()) {
		t.Fatal("half token was enough to allow a call")
	}

	now = now.Add(250 * time.Millisecond)
	if !limiter.allow(context.Background()) {
		t.Fatal("two half tokens did not accumulate to one token")
	}
}

func TestTokenBucketTimeline(t *testing.T) {
	now := time.Unix(0, 0)
	limiter := newTestLimiter(t, 2, 3, func() time.Time { return now })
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
			if got := limiter.allow(context.Background()); got != expected {
				t.Fatalf("batch=%d, attempt=%d: Allow() = %v, want %v",
					batch, attempt+1, got, expected)
			}
		}
		now = now.Add(advances[batch])
	}
}

func TestWaitStopsWhenContextIsCancelledDuringWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var waits int
	limiter := newTestLimiterWithWait(t, 1, 1, time.Now, func(waitCtx context.Context, _ time.Duration) error {
		waits++
		cancel()
		<-waitCtx.Done()
		return waitCtx.Err()
	})
	if !limiter.allow(context.Background()) {
		t.Fatal("initial burst token was rejected")
	}

	if err := limiter.Wait(ctx); err != context.Canceled {
		t.Fatalf("Wait() error = %v, want %v", err, context.Canceled)
	}
	if waits != 1 {
		t.Fatalf("wait function called %d times, want 1", waits)
	}
}

func TestWaitDoesNotConsumeTokenWhenContextIsCancelled(t *testing.T) {
	limiter := newTestLimiter(t, 1, 1, time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := limiter.Wait(ctx); err != context.Canceled {
		t.Fatalf("Wait() error = %v, want %v", err, context.Canceled)
	}
	if !limiter.allow(context.Background()) {
		t.Fatal("cancelled Wait() consumed the available token")
	}
}

func TestWaitRequiresContext(t *testing.T) {
	limiter := newTestLimiter(t, 1, 1, time.Now)
	//nolint:staticcheck // This explicitly verifies the nil-context guard.
	err := limiter.Wait(nil)
	if err == nil {
		t.Fatal("Wait(nil) error = nil, want missing-context error")
	}
}

func assertDecisions(t *testing.T, limiter *RateLimiter, want []bool) {
	t.Helper()
	for attempt, expected := range want {
		if got := limiter.allow(context.Background()); got != expected {
			t.Fatalf("attempt %d: Allow() = %v, want %v", attempt+1, got, expected)
		}
	}
}

func newTestLimiter(t *testing.T, rps float64, burst int, now func() time.Time) *RateLimiter {
	return newTestLimiterWithWait(t, rps, burst, now, waitContext)
}

func newTestLimiterWithWait(
	t *testing.T,
	rps float64,
	burst int,
	now func() time.Time,
	wait func(context.Context, time.Duration) error,
) *RateLimiter {
	t.Helper()
	limiter, err := newWithDependencies(rps, burst, now, wait)
	if err != nil {
		t.Fatalf("newWithDependencies() error = %v", err)
	}
	return limiter
}
