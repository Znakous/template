package positions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"time"

	"github.com/google/uuid"

	api "github.com/Znakous/template/internal/generated"
	"github.com/Znakous/template/internal/http/domainerror"
	"github.com/Znakous/template/internal/http/respond"
	"github.com/Znakous/template/internal/model"
)

type positionUsecase interface {
	Save(ctx context.Context, position model.TripPosition) (model.TripPosition, error)
	List(ctx context.Context, tripID uuid.UUID) ([]model.TripPosition, error)
}

type positionCanceller interface {
	Cancel(ctx context.Context, tripID uuid.UUID)
}

type Handler struct {
	positions positionUsecase
	canceller positionCanceller
	logger    *slog.Logger
}

func New(positions positionUsecase, canceller positionCanceller, logger *slog.Logger) *Handler {
	return &Handler{positions: positions, canceller: canceller, logger: logger}
}

func (h *Handler) CreateTripPosition(w http.ResponseWriter, r *http.Request, tripID api.TripId) {
	data, err := decodePositionData(w, r)
	if err != nil {
		domainerror.WriteBadRequest(w, r, "Request validation failed: "+err.Error())
		return
	}
	if !validCoordinates(data.Coordinates) || data.RecordedAt.After(time.Now().Add(time.Minute)) {
		domainerror.WriteBadRequest(w, r, "Request validation failed")
		return
	}

	position, err := h.positions.Save(r.Context(), model.TripPosition{
		TripID:     uuid.UUID(tripID),
		Latitude:   data.Coordinates.Latitude,
		Longitude:  data.Coordinates.Longitude,
		RecordedAt: data.RecordedAt,
	})
	if err != nil {
		domainerror.Write(w, r, h.logger, err)
		return
	}
	if h.canceller != nil {
		h.canceller.Cancel(r.Context(), position.TripID)
	}
	respond.JSON(w, http.StatusCreated, positionResponse(position))
}

func (h *Handler) ListTripPositions(w http.ResponseWriter, r *http.Request, tripID api.TripId) {
	positions, err := h.positions.List(r.Context(), uuid.UUID(tripID))
	if err != nil {
		domainerror.Write(w, r, h.logger, err)
		return
	}
	response := api.TripPositionsResponse{Positions: make([]api.TripPosition, 0, len(positions))}
	for _, position := range positions {
		response.Positions = append(response.Positions, positionResponse(position))
	}
	respond.JSON(w, http.StatusOK, response)
}

func decodePositionData(w http.ResponseWriter, r *http.Request) (api.PositionData, error) {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return api.PositionData{}, fmt.Errorf("content type must be application/json")
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		return api.PositionData{}, fmt.Errorf("read request body: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	var data api.PositionData
	if err := decoder.Decode(&data); err != nil {
		return api.PositionData{}, fmt.Errorf("decode request body: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return api.PositionData{}, fmt.Errorf("request body must contain one JSON value")
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
		return api.PositionData{}, fmt.Errorf("request body must be a JSON object")
	}
	for _, key := range []string{"coordinates", "recorded_at"} {
		value, ok := fields[key]
		if !ok || isJSONNull(value) {
			return api.PositionData{}, fmt.Errorf("required field %q is missing or null", key)
		}
	}
	var coordinates map[string]json.RawMessage
	if err := json.Unmarshal(fields["coordinates"], &coordinates); err != nil || coordinates == nil {
		return api.PositionData{}, fmt.Errorf("coordinates must be an object")
	}
	for _, key := range []string{"latitude", "longitude"} {
		value, ok := coordinates[key]
		if !ok || isJSONNull(value) {
			return api.PositionData{}, fmt.Errorf("coordinates.%s is missing or null", key)
		}
	}
	return data, nil
}

func isJSONNull(value json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(value), []byte("null"))
}

func validCoordinates(coordinates api.Coordinates) bool {
	return coordinates.Latitude >= -90 && coordinates.Latitude <= 90 &&
		coordinates.Longitude >= -180 && coordinates.Longitude <= 180
}

func positionResponse(position model.TripPosition) api.TripPosition {
	return api.TripPosition{
		Id:     position.ID,
		TripId: api.TripId(position.TripID),
		Coordinates: api.Coordinates{
			Latitude:  position.Latitude,
			Longitude: position.Longitude,
		},
		RecordedAt: position.RecordedAt,
	}
}
