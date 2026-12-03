package tripcommand

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/infra/kafka"
	"github.com/Znakous/template/internal/usecase/trip/create"
)

type tripCreator interface {
	CreateFromCommand(context.Context, create.Input, uuid.UUID) (create.Output, bool, error)
}

type metrics interface {
	CommandConsumed(context.Context, string)
}

type Consumer struct {
	creator tripCreator
	metrics metrics
}

func NewConsumer(creator tripCreator, metrics metrics) *Consumer {
	return &Consumer{creator: creator, metrics: metrics}
}

type command struct {
	CommandID  string    `json:"command_id"`
	UserID     string    `json:"user_id"`
	DriverID   string    `json:"driver_id"`
	StartPoint point     `json:"start_point"`
	EndPoint   point     `json:"end_point"`
	Price      *int64    `json:"price"`
	IssuedAt   time.Time `json:"issued_at"`
}

type point struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

func (c *Consumer) Handle(ctx context.Context, message kafka.Message) error {
	var input command
	if err := json.Unmarshal(message.Value, &input); err != nil {
		return c.failed(ctx, fmt.Errorf("decode create-trip command: %w", err))
	}
	if err := validate(input); err != nil {
		return c.failed(ctx, err)
	}
	commandID, err := parseUUID(input.CommandID, "command_id")
	if err != nil {
		return c.failed(ctx, err)
	}
	userID, err := parseUUID(input.UserID, "user_id")
	if err != nil {
		return c.failed(ctx, err)
	}
	driverID, err := parseUUID(input.DriverID, "driver_id")
	if err != nil {
		return c.failed(ctx, err)
	}
	_, duplicate, err := c.creator.CreateFromCommand(ctx, create.Input{
		UserID: userID, DriverID: driverID,
		StartLatitude: *input.StartPoint.Latitude, StartLongitude: *input.StartPoint.Longitude,
		EndLatitude: *input.EndPoint.Latitude, EndLongitude: *input.EndPoint.Longitude,
		Price: *input.Price,
	}, commandID)
	if err != nil {
		return c.failed(ctx, err)
	}
	if duplicate {
		c.metrics.CommandConsumed(ctx, "duplicate")
		return nil
	}
	c.metrics.CommandConsumed(ctx, "success")
	return nil
}

func (c *Consumer) failed(ctx context.Context, err error) error {
	c.metrics.CommandConsumed(ctx, "error")
	return err
}

func validate(input command) error {
	if input.StartPoint.Latitude == nil || input.StartPoint.Longitude == nil ||
		input.EndPoint.Latitude == nil || input.EndPoint.Longitude == nil {
		return fmt.Errorf("start_point and end_point must include latitude and longitude")
	}
	if input.IssuedAt.IsZero() {
		return fmt.Errorf("issued_at is required")
	}
	if input.Price == nil {
		return fmt.Errorf("price is required")
	}
	return nil
}

func parseUUID(value, name string) (uuid.UUID, error) {
	parsed, err := uuid.Parse(strings.TrimSpace(value))
	if err != nil || parsed == uuid.Nil {
		return uuid.Nil, fmt.Errorf("%s must be a non-empty UUID", name)
	}
	return parsed, nil
}
