package tripcompleted

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Znakous/template/internal/domain/trip"
	"github.com/Znakous/template/internal/infra/kafka"
)

func TestPublishCompleted(t *testing.T) {
	ctrl := gomock.NewController(t)
	producer := NewMockmessagePublisher(ctrl)
	metrics := NewMockmetrics(ctrl)
	moscow := time.FixedZone("MSK", 3*60*60)
	finishedAt := time.Now().In(moscow)
	tripID := uuid.New()
	publisher := NewPublisher(producer, "trip.events.v1", metrics)

	input := trip.Trip{
		ID: tripID, UserID: uuid.New(), DriverID: uuid.New(), Price: 1450,
		StartedAt: finishedAt.Add(-time.Minute), FinishedAt: &finishedAt,
	}
	producer.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, message kafka.Message) error {
			if string(message.Key) != tripID.String() || message.Topic != "trip.events.v1" {
				t.Errorf("unexpected key/topic: %q %q", message.Key, message.Topic)
			}
			var event struct {
				EventID    string    `json:"event_id"`
				EventType  string    `json:"event_type"`
				TripID     string    `json:"trip_id"`
				UserID     string    `json:"user_id"`
				DriverID   string    `json:"driver_id"`
				Price      int64     `json:"price"`
				StartedAt  time.Time `json:"started_at"`
				FinishedAt time.Time `json:"finished_at"`
				OccurredAt time.Time `json:"occurred_at"`
			}
			if err := json.Unmarshal(message.Value, &event); err != nil {
				t.Fatalf("decode event: %v", err)
			}
			headers := make(map[string]string)
			for _, header := range message.Headers {
				headers[header.Key] = string(header.Value)
			}
			if _, err := uuid.Parse(event.EventID); err != nil {
				t.Errorf("event_id is not a UUID: %q", event.EventID)
			}
			if event.EventType != "trip.completed" || event.TripID != tripID.String() ||
				event.UserID != input.UserID.String() || event.DriverID != input.DriverID.String() ||
				event.Price != input.Price || !event.StartedAt.Equal(input.StartedAt) ||
				!event.FinishedAt.Equal(finishedAt) || event.OccurredAt.IsZero() ||
				headers["event_id"] != event.EventID || headers["event_type"] != event.EventType ||
				headers["content-type"] != "application/json" {
				t.Errorf("unexpected event or headers: event=%+v headers=%+v", event, headers)
			}
			if _, offset := event.StartedAt.Zone(); offset != 0 {
				t.Errorf("started_at UTC offset = %d, want 0", offset)
			}
			if _, offset := event.FinishedAt.Zone(); offset != 0 {
				t.Errorf("finished_at UTC offset = %d, want 0", offset)
			}
			return nil
		})
	metrics.EXPECT().EventPublished(gomock.Any(), "trip.completed", "ok")

	err := publisher.PublishCompleted(context.Background(), input)
	if err != nil {
		t.Fatalf("PublishCompleted() error = %v", err)
	}
}

func TestPublishCompletedRecordsFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	producer := NewMockmessagePublisher(ctrl)
	metrics := NewMockmetrics(ctrl)
	finishedAt := time.Now().UTC()
	publisher := NewPublisher(producer, "trip.events.v1", metrics)
	producer.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(errors.New("broker unavailable"))
	metrics.EXPECT().EventPublished(gomock.Any(), "trip.completed", "error")
	err := publisher.PublishCompleted(context.Background(), trip.Trip{
		ID: uuid.New(), FinishedAt: &finishedAt,
	})
	if err == nil {
		t.Fatal("expected publish error")
	}
}
