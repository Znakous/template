package retry

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"time"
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
	return &Retryer{config: config, random: random, wait: wait}, nil
}

func (r *Retryer) Do(
	ctx context.Context,
	operation Operation,
	retryable RetryableFunc,
	retryAfter RetryAfterFunc,
) error {
	if ctx == nil {
		return fmt.Errorf("retry context is required")
	}
	if operation == nil {
		return fmt.Errorf("retry operation is required")
	}
	if retryable == nil {
		return fmt.Errorf("retry classifier is required")
	}

	for attempt := 0; attempt < r.config.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		attemptCtx, cancel := contextForAttempt(ctx, r.config.MaxAttempts-attempt)
		err := operation(attemptCtx)
		cancel()
		if err == nil {
			return nil
		}
		if !retryable(err) || attempt+1 == r.config.MaxAttempts || ctx.Err() != nil {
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
			return fmt.Errorf("wait before retry: %w", err)
		}
	}

	return fmt.Errorf("retry attempts exhausted without a result")
}

func (r *Retryer) backoff(retryIndex int) time.Duration {
	r.randomMu.Lock()
	defer r.randomMu.Unlock()
	random := r.random()
	return r.backoffWithRandom(retryIndex, random)
}
