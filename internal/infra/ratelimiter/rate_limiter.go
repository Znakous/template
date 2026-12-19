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

type Clock interface {
	Now() time.Time
}

type RateLimiter struct {
	mu        sync.Mutex
	rps       float64
	burst     float64
	tokens    float64
	last      time.Time
	now       func() time.Time
	decisions metric.Int64Counter
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func chooseDelay(attempts, responseCode int) time.Duration {
	if attempts < 0 {
		attempts = 0
	}
	delay := 100 * time.Millisecond
	for range attempts {
		if delay >= 2*time.Second {
			delay = 2 * time.Second
			break
		}
		delay *= 2
	}
	if responseCode == http.StatusTooManyRequests && delay < time.Second {
		delay = time.Second
	}
	if delay > 2*time.Second {
		delay = 2 * time.Second
	}
	return delay
}

func New(rps float64, burst int) *RateLimiter {
	return NewWithClock(rps, burst, time.Now)
}

func NewWithClock(rps float64, burst int, now func() time.Time) *RateLimiter {
	if rps <= 0 {
		rps = 1
	}
	if burst <= 0 {
		burst = 1
	}
	if now == nil {
		now = time.Now
	}

	decisions, _ := otel.Meter("trip-service").Int64Counter(
		"tripgo.ratelimit.decisions",
	)
	return &RateLimiter{
		rps:       rps,
		burst:     float64(burst),
		tokens:    float64(burst),
		last:      now(),
		now:       now,
		decisions: decisions,
	}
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
		l.record("allowed")
		return 0
	}
	waitSeconds := (1 - l.tokens) / l.rps
	wait := time.Duration(waitSeconds * float64(time.Second))
	if wait < time.Nanosecond {
		wait = time.Nanosecond
	}
	l.record("wait")
	return wait
}

func (l *RateLimiter) Allow() bool {
	return l.reserve() == 0
}

func (l *RateLimiter) Allows(_ *http.Request) bool {
	return l.Allow()
}

func (l *RateLimiter) Wait(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("rate limiter context is required")
	}
	for {
		if err := ctx.Err(); err != nil {
			l.record("cancelled")
			return err
		}

		wait := l.reserve()
		if wait == 0 {
			return nil
		}

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			l.record("cancelled")
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (l *RateLimiter) record(result string) {
	if l.decisions != nil {
		l.decisions.Add(context.Background(), 1,
			metric.WithAttributes(attribute.String("result", result)),
		)
	}
}
