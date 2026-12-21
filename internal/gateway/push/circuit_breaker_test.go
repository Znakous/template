package push

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/infra/circuitbreaker"
)

func TestCircuitBreakingRequesterRejectsCallsUntilRecoveryProbe(t *testing.T) {
	now := time.Unix(0, 0)
	breaker, err := circuitbreaker.NewWithClock(circuitbreaker.Config{
		FailureThreshold: 1,
		OpenTimeout:      time.Minute,
		SuccessThreshold: 1,
	}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	failure := &ServerError{StatusCode: http.StatusServiceUnavailable}
	calls := 0
	requester, err := NewCircuitBreakingRequester(requesterFunc(func(context.Context, uuid.UUID, uuid.UUID) error {
		calls++
		return failure
	}), breaker)
	if err != nil {
		t.Fatal(err)
	}

	if err := requester.RequestPosition(context.Background(), uuid.New(), uuid.New()); !errors.Is(err, failure) {
		t.Fatalf("first request error = %v, want service failure", err)
	}
	if err := requester.RequestPosition(context.Background(), uuid.New(), uuid.New()); !errors.Is(err, circuitbreaker.ErrOpen) {
		t.Fatalf("open request error = %v, want ErrOpen", err)
	}
	if calls != 1 {
		t.Fatalf("underlying calls while open = %d, want 1", calls)
	}

	now = now.Add(time.Minute)
	requester.requester = requesterFunc(func(context.Context, uuid.UUID, uuid.UUID) error {
		calls++
		return nil
	})
	if err := requester.RequestPosition(context.Background(), uuid.New(), uuid.New()); err != nil {
		t.Fatalf("recovery probe error = %v", err)
	}
	if got := breaker.State(); got != circuitbreaker.StateClosed {
		t.Fatalf("state after recovery probe = %q, want %q", got, circuitbreaker.StateClosed)
	}
}
