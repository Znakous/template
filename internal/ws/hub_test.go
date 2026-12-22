package ws

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/goleak"

	"github.com/Znakous/template/internal/domain/trip"
	"github.com/Znakous/template/internal/generated"
	"github.com/Znakous/template/internal/http/middleware"
)

type testMetrics struct {
	mu       sync.Mutex
	messages map[string]int
	slow     int
}

func (m *testMetrics) messageSent(_ context.Context, result string) {
	m.mu.Lock()
	m.messages[result]++
	m.mu.Unlock()
}

func (m *testMetrics) slowClient(context.Context) {
	m.mu.Lock()
	m.slow++
	m.mu.Unlock()
}

func (m *testMetrics) counts() (int, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.slow, m.messages["dropped"]
}

type testConn struct {
	closed chan struct{}
	once   sync.Once
	pinged chan struct{}
}

type blockingCloseConn struct {
	testConn
	closeStarted chan struct{}
	allowClose   chan struct{}
	forceClosed  chan struct{}
	forceOnce    sync.Once
}

type manualTicker struct {
	ticks   chan time.Time
	stopped chan struct{}
	once    sync.Once
}

func (t *manualTicker) Chan() <-chan time.Time {
	return t.ticks
}

func (t *manualTicker) Stop() {
	t.once.Do(func() { close(t.stopped) })
}

func (c *testConn) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	select {
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	case <-c.closed:
		return 0, nil, errors.New("connection closed")
	}
}

func (*testConn) Write(context.Context, websocket.MessageType, []byte) error {
	return nil
}

func (c *testConn) Ping(context.Context) error {
	if c.pinged != nil {
		select {
		case c.pinged <- struct{}{}:
		default:
		}
	}
	return nil
}

func (c *testConn) Close(websocket.StatusCode, string) error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

func (c *testConn) CloseNow() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

func (c *blockingCloseConn) Close(websocket.StatusCode, string) error {
	close(c.closeStarted)
	<-c.allowClose
	return nil
}

func (c *blockingCloseConn) CloseNow() error {
	c.forceOnce.Do(func() { close(c.forceClosed) })
	return nil
}

func (*testConn) SetReadLimit(int64) {}

func TestWebSocketReceivesCreatedAndCompletedContractEvents(t *testing.T) {
	defer goleak.VerifyNone(t)
	hub, _ := newTestHub(t, Config{
		WriteTimeout:     time.Second,
		PingInterval:     time.Second,
		ClientBufferSize: 4,
	})
	server := newTestServer(hub)
	defer server.Close()

	driverID := uuid.New()
	connection := dial(t, server.URL, driverID)
	defer func() {
		if err := connection.Close(websocket.StatusNormalClosure, "test finished"); err != nil {
			t.Errorf("close WebSocket connection: %v", err)
		}
	}()
	waitForConnections(t, hub, 1)

	created := trip.Trip{ID: uuid.New(), DriverID: driverID}
	if err := hub.NotifyCreated(context.Background(), created); err != nil {
		t.Fatalf("NotifyCreated() error = %v", err)
	}
	assertEvent(t, connection, "trip.created", created.ID)

	completed := trip.Trip{ID: uuid.New(), DriverID: driverID}
	if err := hub.NotifyCompleted(context.Background(), completed); err != nil {
		t.Fatalf("NotifyCompleted() error = %v", err)
	}
	assertEvent(t, connection, "trip.completed", completed.ID)
}

func TestHubPublishesOnlyToMatchingDriver(t *testing.T) {
	defer goleak.VerifyNone(t)
	hub, _ := newTestHub(t, Config{
		WriteTimeout:     time.Second,
		PingInterval:     time.Second,
		ClientBufferSize: 1,
	})
	matchingID := uuid.New()
	otherID := uuid.New()
	matching := newTestClient(hub, matchingID)
	other := newTestClient(hub, otherID)
	if !hub.register(matching) || !hub.register(other) {
		t.Fatal("register() rejected test clients")
	}

	created := trip.Trip{ID: uuid.New(), DriverID: matchingID}
	if err := hub.NotifyCreated(context.Background(), created); err != nil {
		t.Fatalf("NotifyCreated() error = %v", err)
	}
	select {
	case payload := <-matching.queue:
		assertPayload(t, payload, "trip.created", created.ID)
	default:
		t.Fatal("matching driver did not receive the event")
	}
	if len(other.queue) != 0 {
		t.Fatal("event was queued for a different driver")
	}
	hub.unregister(matching)
	matching.forceClose()
	hub.unregister(other)
	other.forceClose()
}

func TestWebSocketDisconnectUnregistersConnection(t *testing.T) {
	defer goleak.VerifyNone(t)
	hub, _ := newTestHub(t, Config{
		WriteTimeout:     time.Second,
		PingInterval:     time.Second,
		ClientBufferSize: 1,
	})
	server := newTestServer(hub)
	defer server.Close()

	driverID := uuid.New()
	connection := dial(t, server.URL, driverID)
	waitForConnections(t, hub, 1)
	if err := connection.Close(websocket.StatusNormalClosure, "client disconnect"); err != nil {
		t.Fatalf("close client connection: %v", err)
	}
	waitForConnections(t, hub, 0)
}

func TestWebSocketPingKeepsLiveClientConnected(t *testing.T) {
	defer goleak.VerifyNone(t)
	hub, _ := newTestHub(t, Config{
		WriteTimeout:     time.Second,
		PingInterval:     time.Second,
		ClientBufferSize: 1,
	})
	ticks := make(chan *manualTicker, 1)
	hub.newTicker = func(time.Duration) ticker {
		current := &manualTicker{ticks: make(chan time.Time, 1), stopped: make(chan struct{})}
		ticks <- current
		return current
	}
	connection := &testConn{closed: make(chan struct{}), pinged: make(chan struct{}, 1)}
	current := newTestClient(hub, uuid.New())
	current.conn = connection
	ctx, cancel := context.WithCancel(context.Background())
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		current.writeLoop(ctx)
	}()
	defer func() {
		cancel()
		<-writerDone
	}()

	var currentTicker *manualTicker
	select {
	case currentTicker = <-ticks:
	case <-time.After(time.Second):
		t.Fatal("writer did not create its ping ticker")
	}
	currentTicker.ticks <- time.Now()
	select {
	case <-connection.pinged:
	case <-time.After(time.Second):
		t.Fatal("writer did not send a ping after its ticker fired")
	}
	select {
	case <-currentTicker.stopped:
		t.Fatal("ping ticker stopped while the connection was still active")
	default:
	}
}

func TestShutdownReturnsAfterForcingConnectionClose(t *testing.T) {
	defer goleak.VerifyNone(t)
	hub, _ := newTestHub(t, Config{
		WriteTimeout:     time.Second,
		PingInterval:     time.Second,
		ClientBufferSize: 1,
	})
	connection := &blockingCloseConn{
		testConn:     testConn{closed: make(chan struct{})},
		closeStarted: make(chan struct{}),
		allowClose:   make(chan struct{}),
		forceClosed:  make(chan struct{}),
	}
	current := newTestClient(hub, uuid.New())
	current.conn = connection
	if !hub.register(current) {
		t.Fatal("register() rejected test client")
	}

	ctx, cancel := context.WithCancel(context.Background())
	shutdownDone := make(chan error, 1)
	go func() {
		shutdownDone <- hub.Shutdown(ctx)
	}()
	select {
	case <-connection.closeStarted:
	case <-time.After(time.Second):
		cancel()
		close(connection.allowClose)
		t.Fatal("shutdown did not start the graceful close")
	}
	cancel()
	select {
	case err := <-shutdownDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Shutdown() error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		close(connection.allowClose)
		t.Fatal("Shutdown() waited for the graceful close after its context expired")
	}
	select {
	case <-connection.forceClosed:
	default:
		t.Fatal("Shutdown() did not force-close the connection")
	}
	close(connection.allowClose)
}

func TestSlowClientIsRemovedWithoutBlockingOtherDrivers(t *testing.T) {
	defer goleak.VerifyNone(t)
	hub, metrics := newTestHub(t, Config{
		WriteTimeout:     time.Second,
		PingInterval:     time.Second,
		ClientBufferSize: 1,
	})
	driverID := uuid.New()
	slow := newTestClient(hub, driverID)
	fast := newTestClient(hub, driverID)
	slow.queue <- []byte("already queued")
	if !hub.register(slow) || !hub.register(fast) {
		t.Fatal("register() rejected test clients")
	}

	created := trip.Trip{ID: uuid.New(), DriverID: driverID}
	if err := hub.NotifyCreated(context.Background(), created); err != nil {
		t.Fatalf("NotifyCreated() error = %v", err)
	}
	select {
	case payload := <-fast.queue:
		assertPayload(t, payload, "trip.created", created.ID)
	default:
		t.Fatal("fast client did not receive the event")
	}
	waitForConnections(t, hub, 1)
	slowCount, messageErrors := metrics.counts()
	if slowCount != 1 || messageErrors != 1 {
		t.Fatalf("WebSocket metrics = slow:%d message errors:%d, want 1 each",
			slowCount, messageErrors)
	}
	if !isClosed(slow.done) {
		t.Fatal("slow client was not closed")
	}
	<-slow.closeDone
	hub.unregister(fast)
	fast.forceClose()
}

func TestShutdownSendsGoingAwayCloseFrame(t *testing.T) {
	defer goleak.VerifyNone(t)
	hub, _ := newTestHub(t, Config{
		WriteTimeout:     time.Second,
		PingInterval:     time.Second,
		ClientBufferSize: 1,
	})
	server := newTestServer(hub)
	defer server.Close()

	connection := dial(t, server.URL, uuid.New())
	waitForConnections(t, hub, 1)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	shutdownDone := make(chan error, 1)
	go func() {
		shutdownDone <- hub.Shutdown(shutdownCtx)
	}()

	_, _, err := connection.Read(shutdownCtx)
	if got := websocket.CloseStatus(err); got != websocket.StatusGoingAway {
		t.Fatalf("close status = %v, want %v (read error: %v)",
			got, websocket.StatusGoingAway, err)
	}
	if err := <-shutdownDone; err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}
	waitForConnections(t, hub, 0)
}

func TestWebSocketRejectsMalformedDriverID(t *testing.T) {
	defer goleak.VerifyNone(t)
	hub, _ := newTestHub(t, Config{
		WriteTimeout:     time.Second,
		PingInterval:     time.Second,
		ClientBufferSize: 1,
	})
	server := newTestServer(hub)
	defer server.Close()

	response, err := http.Get(server.URL + "/ws/v1/drivers/not-a-uuid")
	if err != nil {
		t.Fatalf("GET malformed WebSocket path: %v", err)
	}
	defer func() {
		if err := response.Body.Close(); err != nil {
			t.Errorf("close malformed WebSocket response body: %v", err)
		}
	}()
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", response.StatusCode, http.StatusBadRequest)
	}
	if contentType := response.Header.Get("Content-Type"); contentType != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json", contentType)
	}
	var body api.Problem
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		t.Fatalf("decode problem response: %v", err)
	}
	if body.Code != "invalid_request" || int(body.Status) != http.StatusBadRequest {
		t.Fatalf("problem response = (%q, %d), want (invalid_request, %d)",
			body.Code, body.Status, http.StatusBadRequest)
	}
}

func TestWebSocketRejectsConnectionsDuringShutdownWithProblem(t *testing.T) {
	defer goleak.VerifyNone(t)
	hub, _ := newTestHub(t, Config{
		WriteTimeout:     time.Second,
		PingInterval:     time.Second,
		ClientBufferSize: 1,
	})
	if err := hub.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown hub: %v", err)
	}
	server := newTestServer(hub)
	defer server.Close()

	response, err := http.Get(server.URL + "/ws/v1/drivers/" + uuid.NewString())
	if err != nil {
		t.Fatalf("GET during shutdown: %v", err)
	}
	defer func() {
		if err := response.Body.Close(); err != nil {
			t.Errorf("close shutdown WebSocket response body: %v", err)
		}
	}()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", response.StatusCode, http.StatusServiceUnavailable)
	}
	if contentType := response.Header.Get("Content-Type"); contentType != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json", contentType)
	}
	var body api.Problem
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		t.Fatalf("decode problem response: %v", err)
	}
	if body.Code != "service_unavailable" || int(body.Status) != http.StatusServiceUnavailable {
		t.Fatalf("problem response = (%q, %d), want (service_unavailable, %d)",
			body.Code, body.Status, http.StatusServiceUnavailable)
	}
}

func newTestHub(t *testing.T, config Config) (*Hub, *testMetrics) {
	t.Helper()
	recorder := &testMetrics{messages: make(map[string]int)}
	hub, err := newHub(config, slog.New(slog.NewTextHandler(io.Discard, nil)), recorder)
	if err != nil {
		t.Fatalf("newHub() error = %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := hub.Shutdown(ctx); err != nil {
			t.Errorf("shutdown test WebSocket hub: %v", err)
		}
	})
	return hub, recorder
}

func newTestClient(hub *Hub, driverID uuid.UUID) *client {
	return &client{
		hub:       hub,
		driverID:  driverID,
		conn:      &testConn{closed: make(chan struct{})},
		queue:     make(chan []byte, hub.config.ClientBufferSize),
		done:      make(chan struct{}),
		closeDone: make(chan struct{}),
	}
}

func newTestServer(hub *Hub) *httptest.Server {
	router := chi.NewRouter()
	router.Use(middleware.Logging(slog.New(slog.NewTextHandler(io.Discard, nil))))
	router.Get("/ws/v1/drivers/{driverId}", hub.ServeHTTP)
	return httptest.NewServer(router)
}

func dial(t *testing.T, serverURL string, driverID uuid.UUID) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	url := "ws" + strings.TrimPrefix(serverURL, "http") + "/ws/v1/drivers/" + driverID.String()
	connection, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		t.Fatalf("dial WebSocket: %v", err)
	}
	return connection
}

func assertEvent(t *testing.T, connection *websocket.Conn, eventType string, tripID uuid.UUID) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	messageType, payload, err := connection.Read(ctx)
	if err != nil {
		t.Fatalf("read %s event: %v", eventType, err)
	}
	if messageType != websocket.MessageText {
		t.Fatalf("message type = %v, want text", messageType)
	}
	assertPayload(t, payload, eventType, tripID)
}

func assertPayload(t *testing.T, payload []byte, eventType string, tripID uuid.UUID) {
	t.Helper()
	var got event
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatalf("decode event payload: %v", err)
	}
	if got.Type != eventType || got.TripID != tripID {
		t.Fatalf("event = (%q, %s), want (%q, %s)", got.Type, got.TripID, eventType, tripID)
	}
	if got.OccurredAt.IsZero() || got.OccurredAt.Location() != time.UTC {
		t.Fatalf("occurred_at = %v, want a non-zero UTC timestamp", got.OccurredAt)
	}
}

func waitForConnections(t *testing.T, hub *Hub, want int64) {
	t.Helper()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if got := hub.connectionCount(); got == want {
			return
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("connection count = %d, want %d", hub.connectionCount(), want)
		}
	}
}
