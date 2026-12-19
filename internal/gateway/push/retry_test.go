package push

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	grpcCodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Znakous/template/internal/retry"
)

type requesterFunc func(context.Context, uuid.UUID, uuid.UUID) error

func (f requesterFunc) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	return f(ctx, driverID, tripID)
}

func TestRetryingRequesterRetriesServerError(t *testing.T) {
	var waits []time.Duration
	retryer, err := retry.NewWithDependencies(retry.Config{
		MaxAttempts: 3,
		Initial:     100 * time.Millisecond,
		Max:         time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	}, func() float64 { return 0.5 }, func(_ context.Context, delay time.Duration) error {
		waits = append(waits, delay)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	attempts := 0
	var requestIDs []string
	requester, err := NewRetryingRequester(requesterFunc(func(ctx context.Context, _ uuid.UUID, _ uuid.UUID) error {
		attempts++
		requestIDs = append(requestIDs, requestID(ctx))
		if attempts < 3 {
			return &ServerError{StatusCode: http.StatusServiceUnavailable}
		}
		return nil
	}), retryer)
	if err != nil {
		t.Fatal(err)
	}
	if err := requester.RequestPosition(context.Background(), uuid.New(), uuid.New()); err != nil {
		t.Fatalf("RequestPosition() error = %v", err)
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
	if len(waits) != 2 || waits[0] != 100*time.Millisecond || waits[1] != 200*time.Millisecond {
		t.Fatalf("retry waits = %v, want [100ms 200ms]", waits)
	}
	if len(requestIDs) != attempts || requestIDs[0] == "" {
		t.Fatalf("request IDs = %v, want one non-empty ID per attempt", requestIDs)
	}
	for _, id := range requestIDs[1:] {
		if id != requestIDs[0] {
			t.Fatalf("request IDs changed across retries: %v", requestIDs)
		}
	}
}

func TestRetryingRequesterDoesNotRetryClientError(t *testing.T) {
	retryer, err := retry.NewWithDependencies(retry.Config{
		MaxAttempts: 3,
		Initial:     time.Millisecond,
		Max:         time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	}, func() float64 { return 0.5 }, func(context.Context, time.Duration) error {
		t.Fatal("wait called for non-retryable response")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	attempts := 0
	requester, err := NewRetryingRequester(requesterFunc(func(context.Context, uuid.UUID, uuid.UUID) error {
		attempts++
		return &ClientError{StatusCode: http.StatusBadRequest}
	}), retryer)
	if err != nil {
		t.Fatal(err)
	}
	err = requester.RequestPosition(context.Background(), uuid.New(), uuid.New())
	var clientErr *ClientError
	if !errors.As(err, &clientErr) {
		t.Fatalf("RequestPosition() error = %v, want ClientError", err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
}

func TestRetryingRequesterUsesRetryAfterForTooManyRequests(t *testing.T) {
	var waits []time.Duration
	retryer, err := retry.NewWithDependencies(retry.Config{
		MaxAttempts: 2,
		Initial:     100 * time.Millisecond,
		Max:         time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	}, func() float64 { return 0 }, func(_ context.Context, delay time.Duration) error {
		waits = append(waits, delay)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	attempts := 0
	requester, err := NewRetryingRequester(requesterFunc(func(context.Context, uuid.UUID, uuid.UUID) error {
		attempts++
		if attempts == 1 {
			return &ClientError{
				StatusCode:    http.StatusTooManyRequests,
				RetryAfter:    3 * time.Second,
				HasRetryAfter: true,
			}
		}
		return nil
	}), retryer)
	if err != nil {
		t.Fatal(err)
	}
	if err := requester.RequestPosition(context.Background(), uuid.New(), uuid.New()); err != nil {
		t.Fatalf("RequestPosition() error = %v", err)
	}
	if len(waits) != 1 || waits[0] != 3*time.Second {
		t.Fatalf("retry waits = %v, want [3s]", waits)
	}
}

func TestGRPCRetryClassification(t *testing.T) {
	for _, tt := range []struct {
		name string
		code grpcCodes.Code
		want bool
	}{
		{name: "unavailable", code: grpcCodes.Unavailable, want: true},
		{name: "resource exhausted", code: grpcCodes.ResourceExhausted, want: true},
		{name: "deadline exceeded", code: grpcCodes.DeadlineExceeded, want: true},
		{name: "invalid argument", code: grpcCodes.InvalidArgument, want: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := retryablePushError(status.Error(tt.code, tt.name)); got != tt.want {
				t.Fatalf("retryablePushError() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestRetryAfterParsing(t *testing.T) {
	now := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		name string
		in   string
		want time.Duration
		ok   bool
	}{
		{name: "delta seconds", in: "3", want: 3 * time.Second, ok: true},
		{name: "http date", in: now.Add(5 * time.Second).Format(http.TimeFormat), want: 5 * time.Second, ok: true},
		{name: "date in past", in: now.Add(-time.Second).Format(http.TimeFormat), want: 0, ok: true},
		{name: "invalid", in: "later", want: 0, ok: false},
		{name: "negative", in: "-1", want: 0, ok: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := parseRetryAfter(tt.in, now)
			if got != tt.want || ok != tt.ok {
				t.Fatalf("parseRetryAfter() = (%v, %v), want (%v, %v)", got, ok, tt.want, tt.ok)
			}
		})
	}
}
