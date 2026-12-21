package retry

import (
	"context"
	"errors"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBackoffSequence(t *testing.T) {
	var delays []time.Duration
	retryer := newTestRetryer(t, Config{
		MaxAttempts: 4,
		Initial:     100 * time.Millisecond,
		Max:         time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	}, 0.5, &delays)

	calls := 0
	err := retryer.Do(context.Background(), "test", func(context.Context) error {
		calls++
		if calls < 4 {
			return errors.New("temporary")
		}
		return nil
	}, func(error) bool { return true }, nil)
	if err != nil {
		t.Fatalf("Do() error = %v", err)
	}

	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond}
	assertDurations(t, delays, want)
}

func TestBackoffCapsAtMaximum(t *testing.T) {
	var delays []time.Duration
	retryer := newTestRetryer(t, Config{
		MaxAttempts: 5,
		Initial:     300 * time.Millisecond,
		Max:         500 * time.Millisecond,
		Multiplier:  2,
		Jitter:      0.2,
	}, 0.5, &delays)

	calls := 0
	_ = retryer.Do(context.Background(), "test", func(context.Context) error {
		calls++
		return errors.New("temporary")
	}, func(error) bool { return true }, nil)

	want := []time.Duration{300 * time.Millisecond, 500 * time.Millisecond, 500 * time.Millisecond, 500 * time.Millisecond}
	assertDurations(t, delays, want)
}

func TestJitterStaysWithinConfiguredCorridor(t *testing.T) {
	for _, random := range []float64{0, 0.25, 0.5, 0.75, math.Nextafter(1, 0)} {
		var delays []time.Duration
		retryer := newTestRetryer(t, Config{
			MaxAttempts: 2,
			Initial:     time.Second,
			Max:         2 * time.Second,
			Multiplier:  2,
			Jitter:      0.2,
		}, random, &delays)

		if got := retryer.backoff(0); got < 800*time.Millisecond || got > 1200*time.Millisecond {
			t.Errorf("jitter delay for random=%v is %v, want [800ms, 1.2s]", random, got)
		}
	}
}

func TestRetryAfterOverridesBackoff(t *testing.T) {
	var delays []time.Duration
	retryer := newTestRetryer(t, Config{
		MaxAttempts: 2,
		Initial:     100 * time.Millisecond,
		Max:         time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	}, 0, &delays)

	calls := 0
	err := retryer.Do(context.Background(), "test", func(context.Context) error {
		calls++
		if calls == 1 {
			return errors.New("rate limited")
		}
		return nil
	}, func(error) bool { return true }, func(error) (time.Duration, bool) {
		return 350 * time.Millisecond, true
	})
	if err != nil {
		t.Fatalf("Do() error = %v", err)
	}
	assertDurations(t, delays, []time.Duration{350 * time.Millisecond})
}

func TestNonRetryableErrorIsNotRetried(t *testing.T) {
	var delays []time.Duration
	retryer := newTestRetryer(t, Config{
		MaxAttempts: 3,
		Initial:     time.Millisecond,
		Max:         time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	}, 0.5, &delays)

	calls := 0
	wantErr := errors.New("invalid request")
	err := retryer.Do(context.Background(), "test", func(context.Context) error {
		calls++
		return wantErr
	}, func(error) bool { return false }, nil)
	if !errors.Is(err, wantErr) {
		t.Fatalf("Do() error = %v, want %v", err, wantErr)
	}
	if calls != 1 {
		t.Fatalf("operation called %d times, want 1", calls)
	}
	if len(delays) != 0 {
		t.Fatalf("waits = %v, want none", delays)
	}
}

func TestNewRejectsDisabledJitter(t *testing.T) {
	_, err := New(Config{
		MaxAttempts: 2,
		Initial:     time.Millisecond,
		Max:         time.Second,
		Multiplier:  2,
	})
	if err == nil {
		t.Fatal("New() error = nil, want zero-jitter validation error")
	}
}

func TestCancelledContextStopsBeforeNextAttempt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var delays []time.Duration
	retryer, err := NewWithDependencies(Config{
		MaxAttempts: 3,
		Initial:     time.Second,
		Max:         time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	}, func() float64 { return 0.5 }, func(ctx context.Context, delay time.Duration) error {
		delays = append(delays, delay)
		cancel()
		return ctx.Err()
	})
	if err != nil {
		t.Fatalf("NewWithDependencies() error = %v", err)
	}

	calls := 0
	err = retryer.Do(ctx, "test", func(context.Context) error {
		calls++
		return errors.New("temporary")
	}, func(error) bool { return true }, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Do() error = %v, want context.Canceled", err)
	}
	if calls != 1 {
		t.Fatalf("operation called %d times, want 1", calls)
	}
	if len(delays) != 1 {
		t.Fatalf("waits = %v, want one interrupted wait", delays)
	}
}

func TestAttemptTimeoutsStayWithinTaskDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 900*time.Millisecond)
	defer cancel()
	retryer := newTestRetryer(t, Config{
		MaxAttempts: 3,
		Initial:     time.Millisecond,
		Max:         time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	}, 0.5, new([]time.Duration))

	parentDeadline, _ := ctx.Deadline()
	calls := 0
	err := retryer.Do(ctx, "test", func(attemptCtx context.Context) error {
		calls++
		attemptDeadline, ok := attemptCtx.Deadline()
		if !ok {
			t.Fatal("attempt context has no deadline")
		}
		if attemptDeadline.After(parentDeadline) {
			t.Fatalf("attempt deadline %v is after task deadline %v", attemptDeadline, parentDeadline)
		}
		return context.DeadlineExceeded
	}, func(err error) bool {
		return errors.Is(err, context.DeadlineExceeded)
	}, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Do() error = %v, want deadline exceeded", err)
	}
	if calls != 3 {
		t.Fatalf("operation called %d times, want 3", calls)
	}
}

func TestRetryerSerializesRandomSourceAcrossConcurrentCalls(t *testing.T) {
	var active atomic.Int32
	var concurrentAccess atomic.Bool
	retryer, err := NewWithDependencies(Config{
		MaxAttempts: 2,
		Initial:     time.Millisecond,
		Max:         time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	}, func() float64 {
		if active.Add(1) != 1 {
			concurrentAccess.Store(true)
		}
		runtime.Gosched()
		active.Add(-1)
		return 0.5
	}, func(context.Context, time.Duration) error { return nil })
	if err != nil {
		t.Fatalf("NewWithDependencies() error = %v", err)
	}

	const callers = 64
	var wg sync.WaitGroup
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			calls := 0
			_ = retryer.Do(context.Background(), "test", func(context.Context) error {
				calls++
				if calls == 1 {
					return errors.New("temporary")
				}
				return nil
			}, func(error) bool { return true }, nil)
		}()
	}
	wg.Wait()

	if concurrentAccess.Load() {
		t.Fatal("random source was called concurrently")
	}
}

func newTestRetryer(
	t *testing.T,
	config Config,
	random float64,
	delays *[]time.Duration,
) *Retryer {
	t.Helper()
	retryer, err := NewWithDependencies(config, func() float64 { return random }, func(_ context.Context, delay time.Duration) error {
		*delays = append(*delays, delay)
		return nil
	})
	if err != nil {
		t.Fatalf("NewWithDependencies() error = %v", err)
	}
	return retryer
}

func assertDurations(t *testing.T, got, want []time.Duration) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("delays = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("delay %d = %v, want %v", i, got[i], want[i])
		}
	}
}
