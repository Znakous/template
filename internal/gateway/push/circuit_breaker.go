package push

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/infra/circuitbreaker"
)

type CircuitBreakingRequester struct {
	requester positionRequester
	breaker   *circuitbreaker.Breaker
}

func NewCircuitBreakingRequester(
	requester positionRequester,
	breaker *circuitbreaker.Breaker,
) (*CircuitBreakingRequester, error) {
	if requester == nil {
		return nil, fmt.Errorf("push requester is required")
	}
	if breaker == nil {
		return nil, fmt.Errorf("circuit breaker is required")
	}
	return &CircuitBreakingRequester{requester: requester, breaker: breaker}, nil
}

func (r *CircuitBreakingRequester) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	if ctx == nil {
		return fmt.Errorf("push request context is required")
	}
	return r.breaker.Do(ctx, func(callCtx context.Context) error {
		return r.requester.RequestPosition(callCtx, driverID, tripID)
	}, retryablePushError)
}
