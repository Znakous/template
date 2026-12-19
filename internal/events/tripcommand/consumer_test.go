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
	"go.uber.org/mock/gomock"

	"github.com/Znakous/template/internal/infra/kafka"
	"github.com/Znakous/template/internal/usecase/trip/create"
)

func TestHandleCreateTripCommand(t *testing.T) {
	ctrl := gomock.NewController(t)
	creator := NewMocktripCreator(ctrl)
	metrics := NewMockmetrics(ctrl)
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
	creator.EXPECT().CreateFromCommand(gomock.Any(), create.Input{
		UserID: userID, DriverID: driverID,
		StartLatitude: 59.9, StartLongitude: 30.3,
		EndLatitude: 59.8, EndLongitude: 30.4, Price: 0,
	}, commandID).Return(create.Output{}, false, nil)
	metrics.EXPECT().CommandConsumed(gomock.Any(), "ok")

	if err := consumer.Handle(context.Background(), kafka.Message{Value: payload}); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
}

func TestHandleDuplicateCommand(t *testing.T) {
	ctrl := gomock.NewController(t)
	creator := NewMocktripCreator(ctrl)
	metrics := NewMockmetrics(ctrl)
	consumer := NewConsumer(creator, metrics)
	commandID := uuid.MustParse("a47b10d4-af3c-4e84-a97a-3ca51c0548da")
	payload := `{
		"command_id":"a47b10d4-af3c-4e84-a97a-3ca51c0548da",
		"user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c",
		"driver_id":"8860b315-ec86-42eb-a17c-7c163d721ff5",
		"start_point":{"latitude":59.9,"longitude":30.3},
		"end_point":{"latitude":59.8,"longitude":30.4},
		"price":1450,
		"issued_at":"2026-08-24T12:00:00Z"
	}`
	creator.EXPECT().CreateFromCommand(gomock.Any(), gomock.Any(), commandID).
		Return(create.Output{}, true, nil)
	metrics.EXPECT().CommandConsumed(gomock.Any(), "duplicate")

	if err := consumer.Handle(context.Background(), kafka.Message{Value: []byte(payload)}); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
}

func TestHandleInvalidCommand(t *testing.T) {
	ctrl := gomock.NewController(t)
	consumer := NewConsumer(NewMocktripCreator(ctrl), NewMockmetrics(ctrl))
	if err := consumer.Handle(context.Background(), kafka.Message{Value: []byte(`{"command_id":"bad"}`)}); err == nil {
		t.Fatal("Handle() expected validation error")
	}
}

func TestDeadLetterPreservesOriginalMessage(t *testing.T) {
	ctrl := gomock.NewController(t)
	producer := NewMockmessagePublisher(ctrl)
	metrics := NewMockmetrics(ctrl)
	publisher := NewDeadLetterPublisher(producer, "trip.commands.v1.dlq", slog.New(slog.NewTextHandler(io.Discard, nil)), metrics)
	original := kafka.Message{
		Topic: "trip.commands.v1", Partition: 2, Offset: 18, Key: []byte("driver"),
		Value: []byte(`{"invalid":true}`), Headers: []kafka.Header{{Key: "content-type", Value: []byte("application/json")}},
	}
	producer.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, message kafka.Message) error {
			if message.Topic != "trip.commands.v1.dlq" || string(message.Key) != string(original.Key) ||
				string(message.Value) != string(original.Value) {
				t.Errorf("DLQ did not preserve original message: %+v", message)
			}
			headers := make(map[string]string)
			for _, header := range message.Headers {
				headers[header.Key] = string(header.Value)
			}
			if headers["content-type"] != "application/json" || headers["dlq.original_topic"] != original.Topic ||
				headers["dlq.original_partition"] != "2" || headers["dlq.original_offset"] != "18" ||
				headers["dlq.error"] != "bad payload" || headers["dlq.reason"] == "" || headers["dlq.occurred_at"] == "" {
				t.Errorf("unexpected DLQ headers: %+v", headers)
			}
			return nil
		})
	metrics.EXPECT().CommandConsumed(gomock.Any(), "dlq")
	if err := publisher.Publish(context.Background(), original, errors.New("bad payload")); err != nil {
		t.Fatal(err)
	}
}

func TestDeadLetterPublishFailureLogsMessageMetadataOnly(t *testing.T) {
	ctrl := gomock.NewController(t)
	producer := NewMockmessagePublisher(ctrl)
	var logs strings.Builder
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	metrics := NewMockmetrics(ctrl)
	publisher := NewDeadLetterPublisher(producer, "trip.commands.v1.dlq", logger, metrics)
	original := kafka.Message{
		Topic: "trip.commands.v1", Partition: 2, Offset: 18,
		Key: []byte("driver-123"), Value: []byte(`{"command_id":"sensitive-id"}`),
	}
	producer.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(errors.New("broker unavailable"))

	if err := publisher.Publish(context.Background(), original, errors.New("invalid command")); err == nil {
		t.Fatal("Publish() expected DLQ error")
	}
	for _, field := range []string{
		`"topic":"trip.commands.v1"`,
		`"partition":2`,
		`"offset":18`,
	} {
		if !strings.Contains(logs.String(), field) {
			t.Errorf("log does not contain %s: %s", field, logs.String())
		}
	}
	for _, sensitiveValue := range []string{"driver-123", "sensitive-id", `"payload"`} {
		if strings.Contains(logs.String(), sensitiveValue) {
			t.Errorf("log contains message content %q: %s", sensitiveValue, logs.String())
		}
	}
	for _, field := range []string{`"topic":`, `"partition":`, `"offset":`} {
		if count := strings.Count(logs.String(), field); count != 1 {
			t.Errorf("log contains %q %d times, want once: %s", field, count, logs.String())
		}
	}
}
