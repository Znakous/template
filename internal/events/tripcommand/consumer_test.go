package tripcommand

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/infra/kafka"
	"github.com/Znakous/template/internal/usecase/trip/create"
)

type creatorStub struct {
	input     create.Input
	commandID uuid.UUID
	duplicate bool
	err       error
}

func (s *creatorStub) CreateFromCommand(_ context.Context, input create.Input, commandID uuid.UUID) (create.Output, bool, error) {
	s.input = input
	s.commandID = commandID
	return create.Output{}, s.duplicate, s.err
}

type commandMetricsStub struct {
	results []string
}

func (s *commandMetricsStub) CommandConsumed(_ context.Context, result string) {
	s.results = append(s.results, result)
}

func TestHandleCreateTripCommand(t *testing.T) {
	creator := &creatorStub{}
	metrics := &commandMetricsStub{}
	consumer := NewConsumer(creator, metrics)
	commandID, userID, driverID := uuid.New(), uuid.New(), uuid.New()
	payload, err := json.Marshal(map[string]any{
		"command_id": commandID.String(), "user_id": userID.String(), "driver_id": driverID.String(),
		"start_point": map[string]float64{"latitude": 59.9, "longitude": 30.3},
		"end_point":   map[string]float64{"latitude": 59.8, "longitude": 30.4},
		"price":       0, "issued_at": time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := consumer.Handle(context.Background(), kafka.Message{Value: payload}); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if creator.commandID != commandID || creator.input.UserID != userID || creator.input.DriverID != driverID ||
		creator.input.StartLatitude != 59.9 || creator.input.EndLongitude != 30.4 || creator.input.Price != 0 {
		t.Fatalf("unexpected create input: %+v", creator)
	}
	if len(metrics.results) != 1 || metrics.results[0] != "ok" {
		t.Fatalf("metric results = %v", metrics.results)
	}
}

func TestHandleDuplicateCommand(t *testing.T) {
	creator := &creatorStub{duplicate: true}
	metrics := &commandMetricsStub{}
	consumer := NewConsumer(creator, metrics)
	payload := `{
		"command_id":"a47b10d4-af3c-4e84-a97a-3ca51c0548da",
		"user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c",
		"driver_id":"8860b315-ec86-42eb-a17c-7c163d721ff5",
		"start_point":{"latitude":59.9,"longitude":30.3},
		"end_point":{"latitude":59.8,"longitude":30.4},
		"price":1450,
		"issued_at":"2026-08-24T12:00:00Z"
	}`

	if err := consumer.Handle(context.Background(), kafka.Message{Value: []byte(payload)}); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if len(metrics.results) != 1 || metrics.results[0] != "duplicate" {
		t.Fatalf("metric results = %v", metrics.results)
	}
}

func TestHandleInvalidCommand(t *testing.T) {
	metrics := &commandMetricsStub{}
	consumer := NewConsumer(&creatorStub{}, metrics)
	if err := consumer.Handle(context.Background(), kafka.Message{Value: []byte(`{"command_id":"bad"}`)}); err == nil {
		t.Fatal("Handle() expected validation error")
	}
	if len(metrics.results) != 0 {
		t.Fatalf("failed commands must be counted only after DLQ publish, got %v", metrics.results)
	}
}

type dlqPublisherStub struct {
	message kafka.Message
	err     error
}

type dlqMetricsStub struct {
	results []string
}

func (s *dlqMetricsStub) CommandConsumed(_ context.Context, result string) {
	s.results = append(s.results, result)
}

func (s *dlqPublisherStub) Publish(_ context.Context, message kafka.Message) error {
	s.message = message
	return s.err
}

func TestDeadLetterPreservesOriginalMessage(t *testing.T) {
	producer := &dlqPublisherStub{}
	metrics := &dlqMetricsStub{}
	publisher := NewDeadLetterPublisher(producer, "trip.commands.v1.dlq", slog.New(slog.NewTextHandler(io.Discard, nil)), metrics)
	original := kafka.Message{
		Topic: "trip.commands.v1", Partition: 2, Offset: 18, Key: []byte("driver"),
		Value: []byte(`{"invalid":true}`), Headers: []kafka.Header{{Key: "content-type", Value: []byte("application/json")}},
	}
	if err := publisher.Publish(context.Background(), original, errors.New("bad payload")); err != nil {
		t.Fatal(err)
	}
	if producer.message.Topic != "trip.commands.v1.dlq" || string(producer.message.Key) != string(original.Key) ||
		string(producer.message.Value) != string(original.Value) {
		t.Fatalf("DLQ did not preserve original message: %+v", producer.message)
	}
	headers := make(map[string]string)
	for _, header := range producer.message.Headers {
		headers[header.Key] = string(header.Value)
	}
	if headers["content-type"] != "application/json" || headers["dlq.original_topic"] != original.Topic ||
		headers["dlq.original_partition"] != "2" || headers["dlq.original_offset"] != "18" ||
		headers["dlq.error"] != "bad payload" || headers["dlq.reason"] == "" || headers["dlq.occurred_at"] == "" {
		t.Fatalf("unexpected DLQ headers: %+v", headers)
	}
	if len(metrics.results) != 1 || metrics.results[0] != "dlq" {
		t.Fatalf("metric results = %v", metrics.results)
	}
}

func TestDeadLetterPublishFailureLogsOriginalPayload(t *testing.T) {
	producer := &dlqPublisherStub{err: errors.New("broker unavailable")}
	var logs strings.Builder
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	metrics := &dlqMetricsStub{}
	publisher := NewDeadLetterPublisher(producer, "trip.commands.v1.dlq", logger, metrics)
	original := kafka.Message{
		Topic: "trip.commands.v1", Partition: 2, Offset: 18,
		Key: []byte("driver-123"), Value: []byte(`{"command_id":"sensitive-id"}`),
	}

	if err := publisher.Publish(context.Background(), original, errors.New("invalid command")); err == nil {
		t.Fatal("Publish() expected DLQ error")
	}
	for _, field := range []string{
		`"message_key":"driver-123"`,
		`"payload":"{\"command_id\":\"sensitive-id\"}"`,
		`"topic":"trip.commands.v1"`,
		`"partition":2`,
		`"offset":18`,
	} {
		if !strings.Contains(logs.String(), field) {
			t.Errorf("log does not contain %s: %s", field, logs.String())
		}
	}
	if len(metrics.results) != 0 {
		t.Fatalf("failed DLQ publish must not count as consumed: %v", metrics.results)
	}
}
