//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Znakous/template/internal/domain/trip"
	"github.com/Znakous/template/internal/infra/postgres/transaction"
	repoIdempotency "github.com/Znakous/template/internal/repository/idempotency"
	repoOutbox "github.com/Znakous/template/internal/repository/outbox"
	repoHistory "github.com/Znakous/template/internal/repository/status_history"
	repoTrip "github.com/Znakous/template/internal/repository/trip"
)

const defaultDSN = "postgres://tripgo:tripgo@localhost:5432/tripgo?sslmode=disable" //nolint:gosec // локальный тестовый DSN со заглушками

func dsn() string {
	if v := os.Getenv("DATABASE_URL"); v != "" {
		return v
	}
	return defaultDSN
}

func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn())
	if err != nil {
		t.Fatalf("connect pool: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping db: %v", err)
	}
	return pool
}

func newTrip(driverID uuid.UUID) trip.Trip {
	return trip.Trip{
		ID:             uuid.New(),
		UserID:         uuid.New(),
		DriverID:       driverID,
		StartLatitude:  55.0,
		StartLongitude: 37.0,
		EndLatitude:    56.0,
		EndLongitude:   38.0,
		Price:          100,
		Status:         trip.StatusActive,
		StartedAt:      time.Now().UTC(),
	}
}

func cleanup(t *testing.T, pool *pgxpool.Pool, tripIDs ...uuid.UUID) {
	t.Helper()
	ctx := context.Background()
	for _, id := range tripIDs {
		_, _ = pool.Exec(ctx, `DELETE FROM outbox_events WHERE aggregate_id = $1`, id)
		_, _ = pool.Exec(ctx, `DELETE FROM trip_status_history WHERE trip_id = $1`, id)
		_, _ = pool.Exec(ctx, `DELETE FROM trips WHERE id = $1`, id)
	}
}

func TestOutboxTripCompletionTransaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := startPostgres(t, ctx)
	trips := repoTrip.New(pool)
	history := repoHistory.New(pool)
	outboxRepo, err := repoOutbox.New(pool, time.Second, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	manager := transaction.New(pool, 3*time.Second)
	tr := newTrip(uuid.New())
	t.Cleanup(func() { cleanup(t, pool, tr.ID) })
	if err := trips.Create(context.Background(), tr); err != nil {
		t.Fatalf("create trip: %v", err)
	}

	rollbackErr := errors.New("force rollback after outbox insert")
	err = manager.Do(context.Background(), func(txCtx context.Context) error {
		finished, finishErr := trips.Finish(txCtx, tr.ID, time.Now().UTC())
		if finishErr != nil {
			return finishErr
		}
		from := trip.StatusActive
		if historyErr := history.Add(txCtx, tr.ID, &from, trip.StatusCompleted, nil); historyErr != nil {
			return historyErr
		}
		if storeErr := outboxRepo.StoreTripCompleted(txCtx, finished); storeErr != nil {
			return storeErr
		}
		return rollbackErr
	})
	if !errors.Is(err, rollbackErr) {
		t.Fatalf("expected forced rollback, got %v", err)
	}
	var status string
	if err := pool.QueryRow(context.Background(), `SELECT status FROM trips WHERE id = $1`, tr.ID).Scan(&status); err != nil {
		t.Fatalf("query trip after rollback: %v", err)
	}
	if status != string(trip.StatusActive) {
		t.Fatalf("expected trip update to roll back, got status %q", status)
	}
	var count int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox_events WHERE aggregate_id = $1`, tr.ID).Scan(&count); err != nil {
		t.Fatalf("count outbox events after rollback: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected outbox insert to roll back, got %d events", count)
	}

	err = manager.Do(context.Background(), func(txCtx context.Context) error {
		finished, finishErr := trips.Finish(txCtx, tr.ID, time.Now().UTC())
		if finishErr != nil {
			return finishErr
		}
		from := trip.StatusActive
		if historyErr := history.Add(txCtx, tr.ID, &from, trip.StatusCompleted, nil); historyErr != nil {
			return historyErr
		}
		return outboxRepo.StoreTripCompleted(txCtx, finished)
	})
	if err != nil {
		t.Fatalf("finish trip with outbox event: %v", err)
	}
	var payload []byte
	var eventID uuid.UUID
	if err := pool.QueryRow(context.Background(), `
		SELECT id, payload FROM outbox_events WHERE aggregate_id = $1
	`, tr.ID).Scan(&eventID, &payload); err != nil {
		t.Fatalf("query committed outbox event: %v", err)
	}
	var event struct {
		EventID uuid.UUID `json:"event_id"`
	}
	if err := json.Unmarshal(payload, &event); err != nil {
		t.Fatalf("unmarshal outbox payload: %v", err)
	}
	if event.EventID != eventID {
		t.Fatalf("event ID mismatch: row=%s payload=%s", eventID, event.EventID)
	}
}

func TestOutboxProcessUsesSkipLockedAndRetrySchedule(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := startPostgres(t, ctx)
	repository, err := repoOutbox.New(pool, time.Second, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	tr := newTrip(uuid.New())
	finishedAt := time.Now().UTC()
	tr.Status = trip.StatusCompleted
	tr.FinishedAt = &finishedAt
	t.Cleanup(func() { cleanup(t, pool, tr.ID) })
	if err := repository.StoreTripCompleted(context.Background(), tr); err != nil {
		t.Fatalf("store outbox event: %v", err)
	}

	entered := make(chan repoOutbox.Event, 1)
	release := make(chan struct{})
	firstResult := make(chan error, 1)
	go func() {
		processed, processErr := repository.ProcessBatch(context.Background(), 1, func(_ context.Context, event repoOutbox.Event) (time.Duration, error) {
			entered <- event
			<-release
			return 0, nil
		})
		if processErr == nil && processed != 1 {
			processErr = errors.New("first worker did not process locked event")
		}
		firstResult <- processErr
	}()

	var event repoOutbox.Event
	select {
	case event = <-entered:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("first worker did not lock outbox event")
	}
	secondProcessed, err := repository.ProcessBatch(context.Background(), 1, func(context.Context, repoOutbox.Event) (time.Duration, error) {
		return 0, errors.New("second worker must skip the locked event")
	})
	if err != nil {
		close(release)
		t.Fatalf("second worker process batch: %v", err)
	}
	if secondProcessed != 0 {
		close(release)
		t.Fatalf("expected second worker to skip locked event, processed %d", secondProcessed)
	}
	close(release)
	if err := <-firstResult; err != nil {
		t.Fatalf("first worker process batch: %v", err)
	}
	var publishedAt *time.Time
	if err := pool.QueryRow(context.Background(), `SELECT published_at FROM outbox_events WHERE id = $1`, event.ID).Scan(&publishedAt); err != nil {
		t.Fatalf("query publish state: %v", err)
	}
	if publishedAt == nil {
		t.Fatal("expected event to be marked published")
	}

	retryTrip := newTrip(uuid.New())
	retryTrip.Status = trip.StatusCompleted
	retryTrip.FinishedAt = &finishedAt
	t.Cleanup(func() { cleanup(t, pool, retryTrip.ID) })
	if err := repository.StoreTripCompleted(context.Background(), retryTrip); err != nil {
		t.Fatalf("store retry event: %v", err)
	}
	processed, err := repository.ProcessBatch(context.Background(), 1, func(context.Context, repoOutbox.Event) (time.Duration, error) {
		return time.Hour, errors.New("temporary publish failure")
	})
	if err != nil || processed != 1 {
		t.Fatalf("record failed publish attempt: processed=%d err=%v", processed, err)
	}
	var attempts int
	var lastError string
	if err := pool.QueryRow(context.Background(), `
		SELECT attempts, last_error FROM outbox_events WHERE aggregate_id = $1
	`, retryTrip.ID).Scan(&attempts, &lastError); err != nil {
		t.Fatalf("query retry state: %v", err)
	}
	if attempts != 1 || lastError != "temporary publish failure" {
		t.Fatalf("unexpected retry state: attempts=%d last_error=%q", attempts, lastError)
	}
	processed, err = repository.ProcessBatch(context.Background(), 1, func(context.Context, repoOutbox.Event) (time.Duration, error) {
		return 0, nil
	})
	if err != nil || processed != 0 {
		t.Fatalf("event was selected before retry time: processed=%d err=%v", processed, err)
	}
}

func TestTripCreateGet(t *testing.T) {
	pool := newPool(t)
	repo := repoTrip.New(pool)
	tr := newTrip(uuid.New())
	t.Cleanup(func() { cleanup(t, pool, tr.ID) })

	if err := repo.Create(context.Background(), tr); err != nil {
		t.Fatalf("create: %v", err)
	}
	got, err := repo.GetByID(context.Background(), tr.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.ID != tr.ID || got.Status != trip.StatusActive {
		t.Fatalf("unexpected trip: %+v", got)
	}
}

func TestTripCreateDriverBusy(t *testing.T) {
	pool := newPool(t)
	repo := repoTrip.New(pool)
	driverID := uuid.New()
	t1 := newTrip(driverID)
	t2 := newTrip(driverID)
	t.Cleanup(func() { cleanup(t, pool, t1.ID, t2.ID) })

	if err := repo.Create(context.Background(), t1); err != nil {
		t.Fatalf("create first: %v", err)
	}
	if err := repo.Create(context.Background(), t2); !errors.Is(err, trip.ErrDriverBusy) {
		t.Fatalf("expected ErrDriverBusy, got %v", err)
	}
}

func TestTripFinish(t *testing.T) {
	pool := newPool(t)
	repo := repoTrip.New(pool)
	tr := newTrip(uuid.New())
	t.Cleanup(func() { cleanup(t, pool, tr.ID) })

	if err := repo.Create(context.Background(), tr); err != nil {
		t.Fatalf("create: %v", err)
	}
	finished, err := repo.Finish(context.Background(), tr.ID, time.Now().UTC())
	if err != nil {
		t.Fatalf("finish: %v", err)
	}
	if finished.Status != trip.StatusCompleted {
		t.Fatalf("expected completed, got %q", finished.Status)
	}

	_, err = repo.Finish(context.Background(), tr.ID, time.Now().UTC())
	if !errors.Is(err, trip.ErrTripCompleted) {
		t.Fatalf("expected ErrTripCompleted, got %v", err)
	}

	_, err = repo.Finish(context.Background(), uuid.New(), time.Now().UTC())
	if !errors.Is(err, trip.ErrTripNotFound) {
		t.Fatalf("expected ErrTripNotFound, got %v", err)
	}
}

func TestIdempotencyRepo(t *testing.T) {
	pool := newPool(t)
	repo := repoIdempotency.New(pool)
	trips := repoTrip.New(pool)

	tr := newTrip(uuid.New())
	if err := trips.Create(context.Background(), tr); err != nil {
		t.Fatalf("create trip: %v", err)
	}
	key := uuid.New()
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = pool.Exec(ctx, `DELETE FROM trip_idempotency_keys WHERE key = $1`, key)
		_, _ = pool.Exec(ctx, `DELETE FROM trips WHERE id = $1`, tr.ID)
	})

	if err := repo.Create(context.Background(), key, tr.ID, "hash"); err != nil {
		t.Fatalf("create key: %v", err)
	}
	if err := repo.Create(context.Background(), key, tr.ID, "hash"); !errors.Is(err, trip.ErrIdempotencyKeyExists) {
		t.Fatalf("expected ErrIdempotencyKeyExists, got %v", err)
	}

	rec, err := repo.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("get key: %v", err)
	}
	if rec.TripID != tr.ID || rec.RequestHash != "hash" {
		t.Fatalf("unexpected record: %+v", rec)
	}

	if err := repo.Delete(context.Background(), key); err != nil {
		t.Fatalf("delete key: %v", err)
	}
	if _, err := repo.Get(context.Background(), key); !errors.Is(err, trip.ErrIdempotencyKeyNotFound) {
		t.Fatalf("expected ErrIdempotencyKeyNotFound after delete, got %v", err)
	}
}

func TestStatusHistoryAdd(t *testing.T) {
	pool := newPool(t)
	repo := repoTrip.New(pool)
	history := repoHistory.New(pool)
	tr := newTrip(uuid.New())
	t.Cleanup(func() { cleanup(t, pool, tr.ID) })

	if err := repo.Create(context.Background(), tr); err != nil {
		t.Fatalf("create: %v", err)
	}
	from := trip.StatusActive
	if err := history.Add(context.Background(), tr.ID, &from, trip.StatusCompleted, nil); err != nil {
		t.Fatalf("add history: %v", err)
	}

	var count int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM trip_status_history WHERE trip_id = $1`, tr.ID).Scan(&count); err != nil {
		t.Fatalf("count history: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected 1 history row, got %d", count)
	}
}

func TestTransactionRollback(t *testing.T) {
	pool := newPool(t)
	repo := repoTrip.New(pool)
	history := repoHistory.New(pool)
	manager := transaction.New(pool, 3*time.Second)

	tr := newTrip(uuid.New())
	t.Cleanup(func() { cleanup(t, pool, tr.ID) })

	ctx := context.Background()
	err := manager.Do(ctx, func(txCtx context.Context) error {
		if err := repo.Create(txCtx, tr); err != nil {
			return err
		}
		if err := history.Add(txCtx, tr.ID, nil, trip.StatusActive, nil); err != nil {
			return err
		}
		return errors.New("boom")
	})
	if err == nil {
		t.Fatal("expected tx error")
	}

	var tripCount, historyCount int
	_ = pool.QueryRow(context.Background(), `SELECT count(*) FROM trips WHERE id = $1`, tr.ID).Scan(&tripCount)
	_ = pool.QueryRow(context.Background(), `SELECT count(*) FROM trip_status_history WHERE trip_id = $1`, tr.ID).Scan(&historyCount)
	if tripCount != 0 || historyCount != 0 {
		t.Fatalf("expected rollback (trip=%d history=%d), got (trip=%d history=%d)", 0, 0, tripCount, historyCount)
	}
}
