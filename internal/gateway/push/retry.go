package push

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	grpcCodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Znakous/template/internal/retry"
)

type positionRequester interface {
	RequestPosition(context.Context, uuid.UUID, uuid.UUID) error
}

type RetryingRequester struct {
	requester positionRequester
	retryer   *retry.Retryer
}

func NewRetryingRequester(requester positionRequester, retryer *retry.Retryer) (*RetryingRequester, error) {
	if requester == nil {
		return nil, fmt.Errorf("push requester is required")
	}
	if retryer == nil {
		return nil, fmt.Errorf("retry policy is required")
	}
	return &RetryingRequester{requester: requester, retryer: retryer}, nil
}

func (r *RetryingRequester) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	if ctx == nil {
		return fmt.Errorf("push request context is required")
	}
	ctx = context.WithValue(ctx, requestIDContextKey{}, uuid.NewString())
	return r.retryer.Do(
		ctx,
		"push",
		func(attemptCtx context.Context) error {
			return r.requester.RequestPosition(attemptCtx, driverID, tripID)
		},
		retryablePushError,
		pushRetryAfter,
	)
}

func retryablePushError(err error) bool {
	var clientErr *ClientError
	if errors.As(err, &clientErr) {
		return clientErr.StatusCode == http.StatusTooManyRequests
	}
	var serverErr *ServerError
	if errors.As(err, &serverErr) {
		return serverErr.StatusCode >= http.StatusInternalServerError &&
			serverErr.StatusCode <= 599
	}
	if status.Code(err) == grpcCodes.Unavailable ||
		status.Code(err) == grpcCodes.ResourceExhausted ||
		status.Code(err) == grpcCodes.DeadlineExceeded {
		return true
	}
	var networkErr net.Error
	return errors.As(err, &networkErr) && networkErr.Timeout()
}

func pushRetryAfter(err error) (time.Duration, bool) {
	var clientErr *ClientError
	if errors.As(err, &clientErr) && clientErr.HasRetryAfter {
		return clientErr.RetryAfter, true
	}
	return 0, false
}

func parseRetryAfter(value string, now time.Time) (time.Duration, bool) {
	if seconds, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64); err == nil {
		if seconds < 0 || seconds > (1<<63-1)/int64(time.Second) {
			return 0, false
		}
		return time.Duration(seconds) * time.Second, true
	}
	if date, err := http.ParseTime(value); err == nil {
		delay := date.Sub(now)
		if delay < 0 {
			delay = 0
		}
		return delay, true
	}
	return 0, false
}
