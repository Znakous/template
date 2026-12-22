package kafka

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/Znakous/template/internal/retry"
)

type messagePublisher interface {
	Publish(context.Context, Message) error
}

type RetryingPublisher struct {
	publisher messagePublisher
	retryer   *retry.Retryer
	budget    time.Duration
}

func NewRetryingPublisher(
	publisher messagePublisher,
	retryer *retry.Retryer,
	attemptTimeout time.Duration,
) (*RetryingPublisher, error) {
	if publisher == nil {
		return nil, fmt.Errorf("kafka publisher is required")
	}
	if retryer == nil {
		return nil, fmt.Errorf("retry policy is required")
	}
	if attemptTimeout <= 0 {
		return nil, fmt.Errorf("kafka publish attempt timeout must be positive")
	}
	return &RetryingPublisher{
		publisher: publisher,
		retryer:   retryer,
		budget:    retryer.MaxElapsed(attemptTimeout),
	}, nil
}

func (p *RetryingPublisher) Publish(ctx context.Context, message Message) error {
	if ctx == nil {
		return fmt.Errorf("kafka publish context is required")
	}
	ctx, cancel := context.WithTimeout(ctx, p.budget)
	defer cancel()
	return p.retryer.Do(
		ctx,
		"kafka.publish",
		func(attemptCtx context.Context) error {
			return p.publisher.Publish(attemptCtx, message)
		},
		retryableKafkaError,
		nil,
	)
}

func retryableKafkaError(err error) bool {
	if kerr.IsRetriable(err) {
		return true
	}
	var networkErr net.Error
	return errors.As(err, &networkErr) && networkErr.Timeout()
}
