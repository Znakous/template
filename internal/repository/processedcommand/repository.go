package processedcommand

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/infra/postgres/transaction"
)

type Repository struct {
	database transaction.Executor
}

func New(database transaction.Executor) *Repository {
	return &Repository{database: database}
}

func (r *Repository) Create(ctx context.Context, commandID, tripID uuid.UUID) (bool, error) {
	const query = `
		INSERT INTO processed_commands (command_id, trip_id)
		VALUES ($1, $2)
		ON CONFLICT (command_id) DO NOTHING
	`
	result, err := transaction.ExecutorFromContext(ctx, r.database).Exec(ctx, query, commandID, tripID)
	if err != nil {
		return false, fmt.Errorf("insert processed command: %w", err)
	}
	return result.RowsAffected() == 1, nil
}

func (r *Repository) Exists(ctx context.Context, commandID uuid.UUID) (bool, error) {
	const query = `SELECT EXISTS (SELECT 1 FROM processed_commands WHERE command_id = $1)`
	var exists bool
	if err := transaction.ExecutorFromContext(ctx, r.database).QueryRow(ctx, query, commandID).Scan(&exists); err != nil {
		return false, fmt.Errorf("check processed command: %w", err)
	}
	return exists, nil
}
