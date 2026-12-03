package tripcompleted

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/domain/trip"
	"github.com/Znakous/template/internal/infra/kafka"
)

type publisherStub struct {
	message kafka.Message
	err     error
}

func (s *publisherStub) Publish(_ context.Context, message kafka.Message) error {
	s.message = message
	return s.err
}

type metricsStub struct {
	results []string
}

func (s *metricsStub) EventPublished(_ context.Context, eventType, result string) {
	s.results = append(s.results, eventType+":"+result)
}

func TestPublishCompleted(t *testing.T) {
	producer := &publisherStub{}
	metrics := &metricsStub{}
	finishedAt := time.Now().UTC()
	tripID := uuid.New()
	publisher := NewPublisher(producer, "trip.events.v1", metrics)

	err := publisher.PublishCompleted(context.Background(), trip.Trip{
		ID: tripID, UserID: uuid.New(), DriverID: uuid.New(), Price: 1450,
		StartedAt: finishedAt.Add(-time.Minute), FinishedAt: &finishedAt,
	})
	if err != nil {
		t.Fatalf("PublishCompleted() error = %v", err)
	}

	if string(producer.message.Key) != tripID.String() {
		t.Fatalf("message key = %q, want %q", producer.message.Key, tripID)
	}
	if producer.message.Topic != "trip.events.v1" {
		t.Fatalf("message topic = %q", producer.message.Topic)
	}

	var event struct {
		EventID   string `json:"event_id"`
		EventType string `json:"event_type"`
		TripID    string `json:"trip_id"`
	}
	if err := json.Unmarshal(producer.message.Value, &event); err != nil {
		t.Fatalf("decode event: %v", err)
	}
	if event.EventID == "" || event.EventType != "trip.completed" || event.TripID != tripID.String() {
		t.Fatalf("unexpected event: %+v", event)
	}
	headers := make(map[string]string)
	for _, header := range producer.message.Headers {
		headers[header.Key] = string(header.Value)
	}
	if headers["event_id"] != event.EventID || headers["event_type"] != event.EventType ||
		headers["content-type"] != "application/json" {
		t.Fatalf("unexpected headers: %+v", headers)
	}
	if len(metrics.results) != 1 || metrics.results[0] != "trip.completed:ok" {
		t.Fatalf("metric results = %v", metrics.results)
	}
}

func TestPublishCompletedRecordsFailure(t *testing.T) {
	producer := &publisherStub{err: errors.New("broker unavailable")}
	metrics := &metricsStub{}
	finishedAt := time.Now().UTC()
	publisher := NewPublisher(producer, "trip.events.v1", metrics)
	err := publisher.PublishCompleted(context.Background(), trip.Trip{
		ID: uuid.New(), FinishedAt: &finishedAt,
	})
	if err == nil {
		t.Fatal("expected publish error")
	}
	if len(metrics.results) != 1 || metrics.results[0] != "trip.completed:error" {
		t.Fatalf("metric results = %v", metrics.results)
	}
}
