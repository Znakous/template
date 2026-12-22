//go:generate go tool mockgen -source publisher.go -destination mocks_test.go -package tripcompleted -mock_names messagePublisher=MockmessagePublisher,metrics=Mockmetrics
package tripcompleted

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/domain/trip"
	"github.com/Znakous/template/internal/infra/kafka"
)

const eventType = "trip.completed"

type Event struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

type messagePublisher interface {
	Publish(context.Context, kafka.Message) error
}

type metrics interface {
	EventPublished(context.Context, string, string)
}

type Publisher struct {
	producer messagePublisher
	topic    string
	metrics  metrics
}

func NewPublisher(producer messagePublisher, topic string, metrics metrics) *Publisher {
	return &Publisher{producer: producer, topic: topic, metrics: metrics}
}

func NewEvent(t trip.Trip) (Event, error) {
	if t.FinishedAt == nil {
		return Event{}, fmt.Errorf("completed trip %s has no finished_at", t.ID)
	}
	return Event{
		EventID: uuid.New(), EventType: eventType, TripID: t.ID,
		UserID: t.UserID, DriverID: t.DriverID, Price: t.Price,
		StartedAt: t.StartedAt.UTC(), FinishedAt: t.FinishedAt.UTC(),
		OccurredAt: time.Now().UTC(),
	}, nil
}

func (p *Publisher) PublishCompleted(ctx context.Context, t trip.Trip) error {
	event, err := NewEvent(t)
	if err != nil {
		p.metrics.EventPublished(ctx, eventType, "error")
		return err
	}
	payload, err := json.Marshal(event)
	if err != nil {
		p.metrics.EventPublished(ctx, eventType, "error")
		return fmt.Errorf("marshal trip.completed event: %w", err)
	}

	err = p.producer.Publish(ctx, kafka.Message{
		Topic: p.topic,
		Key:   []byte(t.ID.String()),
		Value: payload,
		Headers: []kafka.Header{
			{Key: "event_type", Value: []byte(eventType)},
			{Key: "event_id", Value: []byte(event.EventID.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
	})
	if err != nil {
		p.metrics.EventPublished(ctx, eventType, "error")
		return err
	}
	p.metrics.EventPublished(ctx, eventType, "ok")
	return nil
}
