package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/Znakous/template/internal/retry"
)

type testPublisher struct {
	calls int
	err   error
}

func (p *testPublisher) Publish(context.Context, Message) error {
	p.calls++
	return p.err
}

func TestRetryingPublisherRetriesKafkaRetriableError(t *testing.T) {
	publisher := &testPublisher{err: kerr.LeaderNotAvailable}
	retryer, err := retry.NewWithDependencies(retry.Config{
		MaxAttempts: 3,
		Initial:     time.Millisecond,
		Max:         time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	}, func() float64 { return 0.5 }, func(context.Context, time.Duration) error {
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	retrying, err := NewRetryingPublisher(publisher, retryer, 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	err = retrying.Publish(context.Background(), Message{Topic: "events"})
	if !errors.Is(err, kerr.LeaderNotAvailable) {
		t.Fatalf("Publish() error = %v, want %v after max attempts", err, kerr.LeaderNotAvailable)
	}
	if publisher.calls != 3 {
		t.Fatalf("Publish() called %d times, want 3", publisher.calls)
	}
}

func TestRetryingPublisherDoesNotRetryPermanentKafkaError(t *testing.T) {
	permanentErr := kerr.MessageTooLarge
	publisher := &testPublisher{err: permanentErr}
	retryer, err := retry.NewWithDependencies(retry.Config{
		MaxAttempts: 3,
		Initial:     time.Millisecond,
		Max:         time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	}, func() float64 { return 0.5 }, func(context.Context, time.Duration) error {
		t.Fatal("wait called for permanent Kafka error")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	retrying, err := NewRetryingPublisher(publisher, retryer, 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	err = retrying.Publish(context.Background(), Message{Topic: "events"})
	if !errors.Is(err, permanentErr) {
		t.Fatalf("Publish() error = %v, want %v", err, permanentErr)
	}
	if publisher.calls != 1 {
		t.Fatalf("Publish() called %d times, want 1", publisher.calls)
	}
}

func TestRetryBudgetIncludesAttemptsAndWorstCaseBackoff(t *testing.T) {
	retryer, err := retry.New(retry.Config{
		MaxAttempts: 3,
		Initial:     100 * time.Millisecond,
		Max:         time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	})
	if err != nil {
		t.Fatal(err)
	}

	want := 3*time.Second + 100*time.Millisecond*120/100 + 200*time.Millisecond*120/100
	if got := retryer.MaxElapsed(time.Second); got != want {
		t.Fatalf("MaxElapsed() = %v, want %v", got, want)
	}
}
