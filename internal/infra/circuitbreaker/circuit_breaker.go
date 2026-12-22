package circuitbreaker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var ErrOpen = errors.New("circuit breaker is open")

type State string

const (
	StateClosed   State = "closed"
	StateOpen     State = "open"
	StateHalfOpen State = "half_open"
)

type Config struct {
	FailureThreshold int
	OpenTimeout      time.Duration
	SuccessThreshold int
}

type Breaker struct {
	mu               sync.Mutex
	config           Config
	now              func() time.Time
	transitions      metric.Int64Counter
	state            State
	failures         int
	halfOpenInFlight int
	halfOpenSuccess  int
	openUntil        time.Time
	generation       uint64
}

func New(config Config) (*Breaker, error) {
	return NewWithClock(config, time.Now)
}

func NewWithClock(config Config, now func() time.Time) (*Breaker, error) {
	if config.FailureThreshold <= 0 {
		return nil, fmt.Errorf("circuit breaker failure threshold must be positive")
	}
	if config.OpenTimeout <= 0 {
		return nil, fmt.Errorf("circuit breaker open timeout must be positive")
	}
	if config.SuccessThreshold <= 0 {
		return nil, fmt.Errorf("circuit breaker success threshold must be positive")
	}
	if now == nil {
		return nil, fmt.Errorf("circuit breaker clock is required")
	}
	transitions, err := otel.Meter("trip-service").Int64Counter("tripgo.circuitbreaker.transitions")
	if err != nil {
		return nil, fmt.Errorf("create circuit breaker transitions counter: %w", err)
	}
	return &Breaker{
		config:      config,
		now:         now,
		transitions: transitions,
		state:       StateClosed,
	}, nil
}

func (b *Breaker) Do(ctx context.Context, operation func(context.Context) error, isFailure func(error) bool) error {
	if ctx == nil {
		return fmt.Errorf("circuit breaker context is required")
	}
	if operation == nil {
		return fmt.Errorf("circuit breaker operation is required")
	}
	if isFailure == nil {
		return fmt.Errorf("circuit breaker failure classifier is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	b.mu.Lock()
	if b.state == StateOpen {
		if b.now().Before(b.openUntil) {
			b.mu.Unlock()
			return ErrOpen
		}
		b.halfOpenInFlight = 0
		b.halfOpenSuccess = 0
		b.transitionLocked(ctx, StateHalfOpen)
	}
	if b.state == StateHalfOpen && b.halfOpenInFlight >= b.config.SuccessThreshold {
		b.mu.Unlock()
		return ErrOpen
	}
	state := b.state
	generation := b.generation
	if state == StateHalfOpen {
		b.halfOpenInFlight++
	}
	b.mu.Unlock()

	err := operation(ctx)
	canceled := err != nil && ctx.Err() != nil
	failed := err != nil && !canceled && isFailure(err)

	b.mu.Lock()
	defer b.mu.Unlock()
	if generation != b.generation {
		return err
	}
	switch state {
	case StateClosed:
		switch {
		case canceled:
			// A caller deadline says nothing about Push Service health.
		case failed:
			b.failures++
			if b.failures >= b.config.FailureThreshold {
				b.openLocked(ctx)
			}
		default:
			b.failures = 0
		}
	case StateHalfOpen:
		b.halfOpenInFlight--
		switch {
		case canceled:
			// Release the probe slot without treating cancellation as recovery.
		case failed:
			b.openLocked(ctx)
		default:
			b.halfOpenSuccess++
			if b.halfOpenSuccess >= b.config.SuccessThreshold {
				b.failures = 0
				b.halfOpenInFlight = 0
				b.halfOpenSuccess = 0
				b.transitionLocked(ctx, StateClosed)
			}
		}
	}
	return err
}

func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

func (b *Breaker) openLocked(ctx context.Context) {
	b.failures = 0
	b.halfOpenInFlight = 0
	b.halfOpenSuccess = 0
	b.openUntil = b.now().Add(b.config.OpenTimeout)
	b.transitionLocked(ctx, StateOpen)
}

func (b *Breaker) transitionLocked(ctx context.Context, state State) {
	if b.state == state {
		return
	}
	b.state = state
	b.generation++
	b.transitions.Add(ctx, 1, metric.WithAttributes(
		attribute.String("operation", "push"),
		attribute.String("state", string(state)),
	))
}
