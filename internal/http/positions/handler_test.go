package positions_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/domain/trip"
	api "github.com/Znakous/template/internal/generated"
	"github.com/Znakous/template/internal/http/positions"
	"github.com/Znakous/template/internal/model"
)

type positionsUsecaseStub struct {
	savePosition model.TripPosition
	saved        model.TripPosition
	listed       []model.TripPosition
	saveErr      error
	listErr      error
	saveCalls    int
}

func (s *positionsUsecaseStub) Save(_ context.Context, position model.TripPosition) (model.TripPosition, error) {
	s.saveCalls++
	s.savePosition = position
	return s.saved, s.saveErr
}

func (s *positionsUsecaseStub) List(context.Context, uuid.UUID) ([]model.TripPosition, error) {
	return s.listed, s.listErr
}

type positionCancellerStub struct {
	tripID uuid.UUID
	calls  int
}

func (s *positionCancellerStub) Cancel(_ context.Context, tripID uuid.UUID) {
	s.calls++
	s.tripID = tripID
}

func TestCreateTripPosition(t *testing.T) {
	tripID := uuid.New()
	recordedAt := time.Now().UTC().Truncate(time.Second)
	usecase := &positionsUsecaseStub{saved: model.TripPosition{
		ID: 7, TripID: tripID, Latitude: 59.935, Longitude: 30.335, RecordedAt: recordedAt,
	}}
	canceller := &positionCancellerStub{}
	handler := positions.New(usecase, canceller, newLogger())
	requestBody := `{"coordinates":{"latitude":59.935,"longitude":30.335},"recorded_at":"` + recordedAt.Format(time.RFC3339) + `"}`
	request := httptest.NewRequest(http.MethodPost, "/api/v1/trips/"+tripID.String()+"/positions", strings.NewReader(requestBody))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()

	handler.CreateTripPosition(recorder, request, api.TripId(tripID))

	if recorder.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusCreated, recorder.Body.String())
	}
	if usecase.saveCalls != 1 || usecase.savePosition.TripID != tripID {
		t.Fatalf("save called %d times with trip %s, want once for %s", usecase.saveCalls, usecase.savePosition.TripID, tripID)
	}
	if canceller.calls != 1 || canceller.tripID != tripID {
		t.Fatalf("cancel called %d times for trip %s, want once for %s", canceller.calls, canceller.tripID, tripID)
	}
	var response api.TripPosition
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if response.Id != 7 || response.TripId.String() != tripID.String() {
		t.Fatalf("response position = %#v, want id 7 and trip %s", response, tripID)
	}
}

func TestCreateTripPositionRejectsInvalidCoordinates(t *testing.T) {
	usecase := &positionsUsecaseStub{}
	handler := positions.New(usecase, nil, newLogger())
	request := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/trips/"+uuid.NewString()+"/positions",
		strings.NewReader(`{"coordinates":{"latitude":91,"longitude":30},"recorded_at":"2026-09-01T10:05:00Z"}`),
	)
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()

	handler.CreateTripPosition(recorder, request, api.TripId(uuid.New()))

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
	if usecase.saveCalls != 0 {
		t.Fatalf("save called %d times for invalid coordinates, want 0", usecase.saveCalls)
	}
}

func TestCreateTripPositionReturnsTripErrors(t *testing.T) {
	usecase := &positionsUsecaseStub{saveErr: trip.ErrTripCompleted}
	handler := positions.New(usecase, nil, newLogger())
	request := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/trips/"+uuid.NewString()+"/positions",
		strings.NewReader(`{"coordinates":{"latitude":59,"longitude":30},"recorded_at":"2026-09-01T10:05:00Z"}`),
	)
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()

	handler.CreateTripPosition(recorder, request, api.TripId(uuid.New()))

	if recorder.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusConflict)
	}
	var problem api.Problem
	if err := json.Unmarshal(recorder.Body.Bytes(), &problem); err != nil {
		t.Fatalf("decode problem response: %v", err)
	}
	if problem.Code != "trip_completed" {
		t.Fatalf("problem code = %q, want trip_completed", problem.Code)
	}
}

func TestListTripPositions(t *testing.T) {
	tripID := uuid.New()
	recordedAt := time.Now().UTC().Truncate(time.Second)
	usecase := &positionsUsecaseStub{listed: []model.TripPosition{
		{ID: 2, TripID: tripID, Latitude: 59, Longitude: 30, RecordedAt: recordedAt},
	}}
	handler := positions.New(usecase, nil, newLogger())
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+tripID.String()+"/positions", nil)

	handler.ListTripPositions(recorder, request, api.TripId(tripID))

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	var response api.TripPositionsResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(response.Positions) != 1 || response.Positions[0].Id != 2 {
		t.Fatalf("response positions = %#v, want one position with id 2", response.Positions)
	}
}

func TestListTripPositionsError(t *testing.T) {
	usecase := &positionsUsecaseStub{listErr: errors.New("db unavailable")}
	handler := positions.New(usecase, nil, newLogger())
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+uuid.NewString()+"/positions", nil)

	handler.ListTripPositions(recorder, request, api.TripId(uuid.New()))

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusInternalServerError)
	}
}

func newLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
