-- +goose NO TRANSACTION
-- +goose Up
CREATE INDEX CONCURRENTLY IF NOT EXISTS processed_commands_processed_at_idx
    ON processed_commands (processed_at);

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS processed_commands_processed_at_idx;
