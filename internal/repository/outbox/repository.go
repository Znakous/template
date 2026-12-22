package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Znakous/template/internal/domain/trip"
	"github.com/Znakous/template/internal/events/tripcompleted"
	"github.com/Znakous/template/internal/infra/postgres/transaction"
)

type Event struct {
	ID          uuid.UUID
	AggregateID uuid.UUID
	EventType   string
	Payload     []byte
	CreatedAt   time.Time
	Attempts    int
}

type Publisher func(context.Context, Event) (time.Duration, error)

type PendingStats struct {
	Count            int64
	OldestAgeSeconds float64
}

type Repository struct {
	pool              *pgxpool.Pool
	queryTimeout      time.Duration
	processingTimeout time.Duration
	now               func() time.Time
}

func New(pool *pgxpool.Pool, queryTimeout, processingTimeout time.Duration) (*Repository, error) {
	if pool == nil {
		return nil, errors.New("outbox database pool is required")
	}
	if queryTimeout <= 0 || processingTimeout <= 0 {
		return nil, errors.New("outbox timeouts must be positive")
	}
	return &Repository{
		pool:              pool,
		queryTimeout:      queryTimeout,
		processingTimeout: processingTimeout,
		now:               time.Now,
	}, nil
}

func (r *Repository) StoreTripCompleted(ctx context.Context, completed trip.Trip) error {
	event, err := tripcompleted.NewEvent(completed)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal trip.completed outbox payload: %w", err)
	}
	_, err = transaction.ExecutorFromContext(ctx, r.pool).Exec(ctx, `
		INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload)
		VALUES ($1, 'trip', $2, $3, $4)
	`, event.EventID, event.TripID, event.EventType, payload)
	if err != nil {
		return fmt.Errorf("insert trip.completed outbox event: %w", err)
	}
	return nil
}

func (r *Repository) ProcessBatch(
	ctx context.Context,
	batchSize int,
	publish Publisher,
) (processed int, err error) {
	if ctx == nil {
		return 0, errors.New("outbox processing context is required")
	}
	if batchSize <= 0 {
		return 0, errors.New("outbox batch size must be positive")
	}
	if publish == nil {
		return 0, errors.New("outbox publisher is required")
	}
	for range batchSize {
		processedOne, processErr := r.processNext(ctx, publish)
		if processErr != nil {
			return processed, processErr
		}
		if !processedOne {
			break
		}
		processed++
	}
	return processed, nil
}

func (r *Repository) processNext(ctx context.Context, publish Publisher) (processed bool, err error) {
	txCtx, cancel := context.WithTimeout(ctx, r.processingTimeout)
	defer cancel()
	tx, err := r.pool.BeginTx(txCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin outbox transaction: %w", err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		rollbackCtx, rollbackCancel := context.WithTimeout(context.WithoutCancel(txCtx), r.queryTimeout)
		defer rollbackCancel()
		if rollbackErr := tx.Rollback(rollbackCtx); rollbackErr != nil && !errors.Is(rollbackErr, pgx.ErrTxClosed) {
			err = errors.Join(err, fmt.Errorf("rollback outbox transaction: %w", rollbackErr))
		}
	}()

	var event Event
	err = tx.QueryRow(txCtx, `
		SELECT candidate.id, candidate.aggregate_id, candidate.event_type,
		       candidate.payload, candidate.created_at, candidate.attempts
		FROM outbox_events AS candidate
		WHERE candidate.published_at IS NULL
		  AND candidate.next_attempt_at <= now()
		  AND NOT EXISTS (
		      SELECT 1
		      FROM outbox_events AS earlier
		      WHERE earlier.aggregate_type = candidate.aggregate_type
		        AND earlier.aggregate_id = candidate.aggregate_id
		        AND earlier.published_at IS NULL
		        AND (earlier.created_at, earlier.id) < (candidate.created_at, candidate.id)
		  )
		ORDER BY candidate.next_attempt_at, candidate.created_at, candidate.id
		LIMIT 1
		FOR UPDATE OF candidate SKIP LOCKED
	`).Scan(&event.ID, &event.AggregateID, &event.EventType, &event.Payload, &event.CreatedAt, &event.Attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("select pending outbox event: %w", err)
	}

	delay, publishErr := publish(txCtx, event)
	if publishErr != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if delay < 0 {
			return false, errors.New("outbox retry delay must not be negative")
		}
		_, err = tx.Exec(txCtx, `
			UPDATE outbox_events
			SET attempts = attempts + 1,
			    next_attempt_at = $2,
			    last_error = $3
			WHERE id = $1
		`, event.ID, r.now().Add(delay), publishErr.Error())
		if err != nil {
			return false, fmt.Errorf("record outbox publish failure: %w", err)
		}
	} else {
		_, err = tx.Exec(txCtx, `
			UPDATE outbox_events
			SET published_at = $2, last_error = NULL
			WHERE id = $1
		`, event.ID, r.now())
		if err != nil {
			return false, fmt.Errorf("mark outbox event published: %w", err)
		}
	}

	if err = tx.Commit(txCtx); err != nil {
		return false, fmt.Errorf("commit outbox event transaction: %w", err)
	}
	committed = true
	return true, nil
}

func (r *Repository) PendingStats(ctx context.Context) (PendingStats, error) {
	if ctx == nil {
		return PendingStats{}, errors.New("outbox stats context is required")
	}
	queryCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	var stats PendingStats
	err := r.pool.QueryRow(queryCtx, `
		SELECT count(*),
		       COALESCE(EXTRACT(EPOCH FROM (now() - min(created_at))), 0)::double precision
		FROM outbox_events
		WHERE published_at IS NULL
	`).Scan(&stats.Count, &stats.OldestAgeSeconds)
	if err != nil {
		return PendingStats{}, fmt.Errorf("query pending outbox stats: %w", err)
	}
	return stats, nil
}
