package positions

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

type LimitedRequester struct {
	requester PositionRequester
	limiter   Limiter
}

func NewLimitedRequester(requester PositionRequester, limiter Limiter) (*LimitedRequester, error) {
	if requester == nil {
		return nil, fmt.Errorf("position requester is required")
	}
	if limiter == nil {
		return nil, fmt.Errorf("rate limiter is required")
	}
	return &LimitedRequester{requester: requester, limiter: limiter}, nil
}

func (r *LimitedRequester) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	if err := r.limiter.Wait(ctx); err != nil {
		return err
	}
	return r.requester.RequestPosition(ctx, driverID, tripID)
}
