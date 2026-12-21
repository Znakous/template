//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package finish

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/domain/trip"
)

type (
	tripRepository interface {
		Finish(ctx context.Context, id uuid.UUID, finishedAt time.Time) (trip.Trip, error)
	}

	statusHistoryRepository interface {
		Add(ctx context.Context, tripID uuid.UUID, fromStatus *trip.Status, toStatus trip.Status, reason *string) error
	}

	txManager interface {
		Do(ctx context.Context, fn func(ctx context.Context) error) error
	}

	metrics interface {
		TripCompleted(ctx context.Context)
	}

	completionEventPublisher interface {
		PublishCompleted(ctx context.Context, t trip.Trip) error
	}

	tripFinishedNotifier interface {
		Finish(tripID uuid.UUID)
	}

	tripCacheInvalidator interface {
		Invalidate(tripID uuid.UUID)
	}

	tripEventNotifier interface {
		NotifyCompleted(context.Context, trip.Trip) error
	}
)
