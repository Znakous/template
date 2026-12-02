-- +goose NO TRANSACTION
-- +goose Up
ALTER TABLE trips ADD COLUMN IF NOT EXISTS last_position_at TIMESTAMPTZ;

CREATE INDEX CONCURRENTLY IF NOT EXISTS trips_active_stale_position_idx
    ON trips ((COALESCE(last_position_at, started_at)), id)
    WHERE status = 'active';

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS trips_active_stale_position_idx;
ALTER TABLE trips DROP COLUMN IF EXISTS last_position_at;
