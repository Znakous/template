//go:generate go tool mockgen -source=interfaces.go -destination=mocks_test.go -package=outbox
package outbox

import (
	"context"
	"time"

	"github.com/Znakous/template/internal/infra/kafka"
	"github.com/Znakous/template/internal/repository/outbox"
)

type Store interface {
	ProcessBatch(context.Context, int, outbox.Publisher) (int, error)
	PendingStats(context.Context) (outbox.PendingStats, error)
}

type Publisher interface {
	Publish(context.Context, kafka.Message) error
}

type Metrics interface {
	Pending(context.Context, int64)
	Published(context.Context, string)
	Age(context.Context, time.Duration)
}

type EventMetrics interface {
	EventPublished(context.Context, string, string)
}
