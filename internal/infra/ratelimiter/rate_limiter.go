package ratelimiter

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type RateLimiter struct {
	mu        sync.Mutex
	rps       float64
	burst     float64
	tokens    float64
	last      time.Time
	now       func() time.Time
	wait      func(context.Context, time.Duration) error
	decisions metric.Int64Counter
}

func New(rps float64, burst int) (*RateLimiter, error) {
	return NewWithClock(rps, burst, time.Now)
}

func NewWithClock(rps float64, burst int, now func() time.Time) (*RateLimiter, error) {
	return newWithDependencies(rps, burst, now, waitContext)
}

func newWithDependencies(
	rps float64,
	burst int,
	now func() time.Time,
	wait func(context.Context, time.Duration) error,
) (*RateLimiter, error) {
	if rps <= 0 {
		rps = 1
	}
	if burst <= 0 {
		burst = 1
	}
	if now == nil {
		now = time.Now
	}
	if wait == nil {
		return nil, fmt.Errorf("rate limiter wait function is required")
	}

	decisions, err := otel.Meter("trip-service").Int64Counter(
		"tripgo.ratelimit.decisions",
	)
	if err != nil {
		return nil, fmt.Errorf("create rate limiter decisions counter: %w", err)
	}
	return &RateLimiter{
		rps:       rps,
		burst:     float64(burst),
		tokens:    float64(burst),
		last:      now(),
		now:       now,
		wait:      wait,
		decisions: decisions,
	}, nil
}

func (l *RateLimiter) refill(now time.Time) {
	if now.Before(l.last) {
		l.last = now
		return
	}
	elapsed := now.Sub(l.last).Seconds()
	l.tokens += elapsed * l.rps
	if l.tokens > l.burst {
		l.tokens = l.burst
	}
	l.last = now
}

func (l *RateLimiter) reserve() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()
	l.refill(now)
	if l.tokens >= 1 {
		l.tokens--
		return 0
	}
	waitSeconds := (1 - l.tokens) / l.rps
	wait := time.Duration(waitSeconds * float64(time.Second))
	if wait < time.Nanosecond {
		wait = time.Nanosecond
	}
	return wait
}

func (l *RateLimiter) allow(ctx context.Context) bool {
	allowed := l.reserve() == 0
	if allowed {
		l.record(ctx, "allowed")
	} else {
		l.record(ctx, "throttled")
	}
	return allowed
}

func (l *RateLimiter) Allows(request *http.Request) bool {
	if request == nil {
		return false
	}
	return l.allow(request.Context())
}

func (l *RateLimiter) Wait(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("rate limiter context is required")
	}
	throttled := false
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		wait := l.reserve()
		if wait == 0 {
			l.record(ctx, "allowed")
			return nil
		}
		if !throttled {
			l.record(ctx, "throttled")
			throttled = true
		}

		if err := l.wait(ctx, wait); err != nil {
			return err
		}
	}
}

func waitContext(ctx context.Context, delay time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (l *RateLimiter) record(ctx context.Context, result string) {
	if l.decisions != nil {
		l.decisions.Add(ctx, 1, metric.WithAttributes(
			attribute.String("operation", "push"),
			attribute.String("result", result),
		),
		)
	}
}
