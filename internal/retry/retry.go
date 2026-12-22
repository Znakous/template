package retry

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type Config struct {
	MaxAttempts int
	Initial     time.Duration
	Max         time.Duration
	Multiplier  float64
	Jitter      float64
}

type (
	RetryableFunc  func(error) bool
	RetryAfterFunc func(error) (time.Duration, bool)
	Operation      func(context.Context) error
	WaitFunc       func(context.Context, time.Duration) error
)

type Retryer struct {
	config   Config
	randomMu sync.Mutex
	random   func() float64
	wait     WaitFunc
	attempts metric.Int64Counter
}

func New(config Config) (*Retryer, error) {
	return NewWithDependencies(config, rand.Float64, waitContext)
}

func NewWithDependencies(config Config, random func() float64, wait WaitFunc) (*Retryer, error) {
	if config.MaxAttempts <= 0 {
		return nil, fmt.Errorf("retry max attempts must be positive")
	}
	if config.Initial <= 0 || config.Max <= 0 || config.Initial > config.Max {
		return nil, fmt.Errorf("retry initial and max durations must be positive, with initial no greater than max")
	}
	if config.Multiplier < 1 || math.IsNaN(config.Multiplier) || math.IsInf(config.Multiplier, 0) {
		return nil, fmt.Errorf("retry multiplier must be finite and at least 1")
	}
	if config.Jitter <= 0 || config.Jitter > 1 || math.IsNaN(config.Jitter) {
		return nil, fmt.Errorf("retry jitter must be greater than 0 and no greater than 1")
	}
	if random == nil {
		return nil, fmt.Errorf("retry random source is required")
	}
	if wait == nil {
		return nil, fmt.Errorf("retry wait function is required")
	}
	attempts, err := otel.Meter("trip-service").Int64Counter("tripgo.retry.attempts")
	if err != nil {
		return nil, fmt.Errorf("create retry attempts counter: %w", err)
	}
	return &Retryer{config: config, random: random, wait: wait, attempts: attempts}, nil
}

func (r *Retryer) Do(
	ctx context.Context,
	operationName string,
	operation Operation,
	retryable RetryableFunc,
	retryAfter RetryAfterFunc,
) error {
	if ctx == nil {
		return fmt.Errorf("retry context is required")
	}
	if operationName == "" {
		return fmt.Errorf("retry operation name is required")
	}
	if operation == nil {
		return fmt.Errorf("retry operation is required")
	}
	if retryable == nil {
		return fmt.Errorf("retry classifier is required")
	}

	retryPending := false
	for attempt := 0; attempt < r.config.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			if retryPending {
				r.record(ctx, operationName, "exhausted")
			}
			return err
		}
		if retryPending {
			r.record(ctx, operationName, "retry")
		}

		attemptCtx, cancel := contextForAttempt(ctx, r.config.MaxAttempts-attempt)
		err := operation(attemptCtx)
		cancel()
		if err == nil {
			r.record(ctx, operationName, "success")
			return nil
		}
		if !retryable(err) {
			return err
		}
		if attempt+1 == r.config.MaxAttempts || ctx.Err() != nil {
			r.record(ctx, operationName, "exhausted")
			return err
		}

		delay, hasRetryAfter := time.Duration(0), false
		if retryAfter != nil {
			delay, hasRetryAfter = retryAfter(err)
		}
		if !hasRetryAfter {
			delay = r.backoff(attempt)
		} else if delay < 0 {
			delay = 0
		}
		if err := r.wait(ctx, delay); err != nil {
			r.record(ctx, operationName, "exhausted")
			return fmt.Errorf("wait before retry: %w", err)
		}
		retryPending = true
	}

	return fmt.Errorf("retry attempts exhausted without a result")
}

func (r *Retryer) record(ctx context.Context, operation, outcome string) {
	r.attempts.Add(ctx, 1, metric.WithAttributes(
		attribute.String("operation", operation),
		attribute.String("outcome", outcome),
	))
}

func (r *Retryer) backoff(retryIndex int) time.Duration {
	r.randomMu.Lock()
	defer r.randomMu.Unlock()
	random := r.random()
	return r.backoffWithRandom(retryIndex, random)
}
