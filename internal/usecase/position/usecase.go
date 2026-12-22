package position

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/model"
)

type Usecase struct {
	transactions txManager
	repository   repository
	trips        tripRepository
	queryTimeout time.Duration
	metrics      metrics
	publisher    positionPublisher
	cache        tripCacheInvalidator
}

func New(
	transactions txManager,
	repository repository,
	trips tripRepository,
	queryTimeout time.Duration,
	metrics metrics,
	publishers ...positionPublisher,
) *Usecase {
	usecase := &Usecase{
		transactions: transactions,
		repository:   repository,
		trips:        trips,
		queryTimeout: queryTimeout,
		metrics:      metrics,
	}
	if len(publishers) > 0 {
		usecase.publisher = publishers[0]
	}
	return usecase
}

func (u *Usecase) SetTripCacheInvalidator(cache tripCacheInvalidator) {
	u.cache = cache
}

func (u *Usecase) Save(ctx context.Context, position model.TripPosition) (model.TripPosition, error) {
	queryCtx, cancel := context.WithTimeout(ctx, u.queryTimeout)
	defer cancel()

	var saved model.TripPosition
	err := u.transactions.Do(queryCtx, func(txCtx context.Context) error {
		var err error
		saved, err = u.repository.Save(txCtx, position)
		if err != nil {
			return fmt.Errorf("save trip position: %w", err)
		}
		return nil
	})
	if err != nil {
		return model.TripPosition{}, fmt.Errorf("save trip position transaction: %w", err)
	}
	if u.cache != nil {
		u.cache.Invalidate(saved.TripID)
	}
	u.metrics.PositionSaved(ctx)
	if u.publisher != nil {
		u.publisher.Publish(saved)
	}
	return saved, nil
}

func (u *Usecase) List(ctx context.Context, tripID uuid.UUID) ([]model.TripPosition, error) {
	queryCtx, cancel := context.WithTimeout(ctx, u.queryTimeout)
	defer cancel()

	if _, err := u.trips.GetByID(queryCtx, tripID); err != nil {
		return nil, fmt.Errorf("get trip before listing positions: %w", err)
	}
	positions, err := u.repository.List(queryCtx, tripID)
	if err != nil {
		return nil, fmt.Errorf("list trip positions: %w", err)
	}
	return positions, nil
}

func (u *Usecase) FindStaleTrips(ctx context.Context, staleAfter time.Duration) ([]model.StaleTrip, error) {
	queryCtx, cancel := context.WithTimeout(ctx, u.queryTimeout)
	defer cancel()

	trips, err := u.repository.FindStaleTrips(queryCtx, staleAfter)
	if err != nil {
		return nil, fmt.Errorf("find stale trips: %w", err)
	}
	return trips, nil
}
