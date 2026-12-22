package ws

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Znakous/template/internal/domain/trip"
	"github.com/Znakous/template/internal/http/domainerror"
)

type Config struct {
	WriteTimeout     time.Duration
	PingInterval     time.Duration
	ClientBufferSize int
}

type metrics interface {
	messageSent(context.Context, string)
	slowClient(context.Context)
}

type conn interface {
	Read(context.Context) (websocket.MessageType, []byte, error)
	Write(context.Context, websocket.MessageType, []byte) error
	Ping(context.Context) error
	Close(websocket.StatusCode, string) error
	CloseNow() error
	SetReadLimit(int64)
}

type ticker interface {
	Chan() <-chan time.Time
	Stop()
}

type wallTicker struct {
	*time.Ticker
}

func (t wallTicker) Chan() <-chan time.Time {
	return t.C
}

type Hub struct {
	mu        sync.Mutex
	clients   map[uuid.UUID]map[*client]struct{}
	closed    bool
	closedCh  chan struct{}
	count     atomic.Int64
	config    Config
	metrics   metrics
	logger    *slog.Logger
	newTicker func(time.Duration) ticker
}

type client struct {
	hub       *Hub
	driverID  uuid.UUID
	conn      conn
	queue     chan []byte
	done      chan struct{}
	closeOnce sync.Once
	forceOnce sync.Once
	doneOnce  sync.Once
	closeDone chan struct{}
}

type event struct {
	Type       string    `json:"type"`
	TripID     uuid.UUID `json:"trip_id"`
	OccurredAt time.Time `json:"occurred_at"`
}

func New(config Config, logger *slog.Logger) (*Hub, error) {
	if logger == nil {
		return nil, errors.New("WebSocket logger is required")
	}
	if config.WriteTimeout <= 0 {
		return nil, errors.New("WebSocket write timeout must be positive")
	}
	if config.PingInterval <= 0 {
		return nil, errors.New("WebSocket ping interval must be positive")
	}
	if config.ClientBufferSize <= 0 {
		return nil, errors.New("WebSocket client buffer size must be positive")
	}

	hub := &Hub{
		clients:  make(map[uuid.UUID]map[*client]struct{}),
		closedCh: make(chan struct{}),
		config:   config,
		logger:   logger,
		newTicker: func(interval time.Duration) ticker {
			return wallTicker{time.NewTicker(interval)}
		},
	}
	instruments, err := newMetrics(&hub.count)
	if err != nil {
		return nil, err
	}
	hub.metrics = instruments
	return hub, nil
}

func newHub(config Config, logger *slog.Logger, instruments metrics) (*Hub, error) {
	if logger == nil {
		return nil, errors.New("WebSocket logger is required")
	}
	if config.WriteTimeout <= 0 {
		return nil, errors.New("WebSocket write timeout must be positive")
	}
	if config.PingInterval <= 0 {
		return nil, errors.New("WebSocket ping interval must be positive")
	}
	if config.ClientBufferSize <= 0 {
		return nil, errors.New("WebSocket client buffer size must be positive")
	}
	if instruments == nil {
		return nil, errors.New("WebSocket metrics are required")
	}
	return &Hub{
		clients:  make(map[uuid.UUID]map[*client]struct{}),
		closedCh: make(chan struct{}),
		config:   config,
		metrics:  instruments,
		logger:   logger,
		newTicker: func(interval time.Duration) ticker {
			return wallTicker{time.NewTicker(interval)}
		},
	}, nil
}

func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r == nil {
		domainerror.WriteBadRequest(w, nil, "Request is required")
		return
	}
	if h.isClosed() {
		domainerror.WriteServiceUnavailable(w, r)
		return
	}
	driverID, err := uuid.Parse(chi.URLParam(r, "driverId"))
	if err != nil {
		domainerror.WriteBadRequest(w, r, "driverId must be a UUID")
		return
	}

	socket, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	socket.SetReadLimit(1024)
	current := &client{
		hub:       h,
		driverID:  driverID,
		conn:      socket,
		queue:     make(chan []byte, h.config.ClientBufferSize),
		done:      make(chan struct{}),
		closeDone: make(chan struct{}),
	}
	if !h.register(current) {
		current.forceClose()
		return
	}

	go current.writeLoop(r.Context())
	current.readLoop(r.Context())
	h.unregister(current)
	current.forceClose()
}

func (h *Hub) NotifyCreated(ctx context.Context, created trip.Trip) error {
	return h.publish(ctx, created.DriverID, event{
		Type:       "trip.created",
		TripID:     created.ID,
		OccurredAt: time.Now().UTC(),
	})
}

func (h *Hub) NotifyCompleted(ctx context.Context, completed trip.Trip) error {
	return h.publish(ctx, completed.DriverID, event{
		Type:       "trip.completed",
		TripID:     completed.ID,
		OccurredAt: time.Now().UTC(),
	})
}

func (h *Hub) publish(ctx context.Context, driverID uuid.UUID, update event) error {
	if ctx == nil {
		return errors.New("WebSocket event context is required")
	}
	payload, err := json.Marshal(update)
	if err != nil {
		return fmt.Errorf("encode WebSocket event: %w", err)
	}

	h.mu.Lock()
	targets := make([]*client, 0, len(h.clients[driverID]))
	for target := range h.clients[driverID] {
		targets = append(targets, target)
	}
	h.mu.Unlock()

	for _, target := range targets {
		select {
		case <-target.done:
			continue
		default:
		}
		select {
		case target.queue <- payload:
		default:
			h.metrics.messageSent(ctx, "dropped")
			h.dropSlowClient(ctx, target)
		}
	}
	return nil
}

func (h *Hub) register(current *client) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return false
	}
	if h.clients[current.driverID] == nil {
		h.clients[current.driverID] = make(map[*client]struct{})
	}
	h.clients[current.driverID][current] = struct{}{}
	h.count.Add(1)
	return true
}

func (h *Hub) unregister(current *client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	connections := h.clients[current.driverID]
	if _, ok := connections[current]; !ok {
		return
	}
	delete(connections, current)
	if len(connections) == 0 {
		delete(h.clients, current.driverID)
	}
	h.count.Add(-1)
}

func (h *Hub) dropSlowClient(ctx context.Context, current *client) {
	h.mu.Lock()
	connections := h.clients[current.driverID]
	_, registered := connections[current]
	if registered {
		delete(connections, current)
		if len(connections) == 0 {
			delete(h.clients, current.driverID)
		}
		h.count.Add(-1)
	}
	h.mu.Unlock()
	if !registered {
		return
	}
	h.metrics.slowClient(ctx)
	current.initiateClose(websocket.StatusPolicyViolation, "client cannot keep up")
}

func (h *Hub) isClosed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.closed
}

func (h *Hub) connectionCount() int64 {
	return h.count.Load()
}

func (h *Hub) Shutdown(ctx context.Context) error {
	if ctx == nil {
		return errors.New("WebSocket shutdown context is required")
	}
	h.mu.Lock()
	if h.closed {
		closedCh := h.closedCh
		h.mu.Unlock()
		select {
		case <-closedCh:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	h.closed = true
	targets := make([]*client, 0, h.count.Load())
	for _, connections := range h.clients {
		for current := range connections {
			targets = append(targets, current)
		}
	}
	h.clients = make(map[uuid.UUID]map[*client]struct{})
	h.count.Store(0)
	h.mu.Unlock()

	for _, current := range targets {
		current.initiateClose(websocket.StatusGoingAway, "server is shutting down")
	}

	var shutdownErr error
	for _, current := range targets {
		select {
		case <-current.closeDone:
		case <-ctx.Done():
			shutdownErr = ctx.Err()
			for _, target := range targets {
				target.forceClose()
			}
			break
		}
		if shutdownErr != nil {
			break
		}
	}
	h.mu.Lock()
	close(h.closedCh)
	h.mu.Unlock()
	return shutdownErr
}

func (c *client) readLoop(ctx context.Context) {
	for {
		if _, _, err := c.conn.Read(ctx); err != nil {
			return
		}
	}
}

func (c *client) writeLoop(ctx context.Context) {
	pings := c.hub.newTicker(c.hub.config.PingInterval)
	defer pings.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-ctx.Done():
			c.forceClose()
			return
		case <-pings.Chan():
			pingCtx, cancel := context.WithTimeout(ctx, c.hub.config.WriteTimeout)
			err := c.conn.Ping(pingCtx)
			cancel()
			if err != nil {
				c.hub.logger.WarnContext(ctx, "WebSocket ping failed", "error", err)
				c.forceClose()
				return
			}
		case payload := <-c.queue:
			writeCtx, cancel := context.WithTimeout(ctx, c.hub.config.WriteTimeout)
			err := c.conn.Write(writeCtx, websocket.MessageText, payload)
			cancel()
			if err != nil {
				c.hub.metrics.messageSent(ctx, "dropped")
				c.hub.logger.WarnContext(ctx, "WebSocket event write failed", "error", err)
				c.forceClose()
				return
			}
			c.hub.metrics.messageSent(ctx, "ok")
		}
	}
}

func (c *client) initiateClose(code websocket.StatusCode, reason string) {
	c.closeOnce.Do(func() {
		close(c.done)
		go func() {
			defer c.markClosed()
			if err := c.conn.Close(code, reason); err != nil {
				c.hub.logger.Debug("WebSocket close handshake ended with an error", "error", err)
			}
		}()
	})
}

func (c *client) forceClose() {
	c.closeOnce.Do(func() {
		close(c.done)
	})
	c.forceOnce.Do(func() {
		if err := c.conn.CloseNow(); err != nil {
			c.hub.logger.Debug("force-closing WebSocket connection failed", "error", err)
		}
		c.markClosed()
	})
}

func (c *client) markClosed() {
	c.doneOnce.Do(func() {
		close(c.closeDone)
	})
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

type instrumentMetrics struct {
	messages    metric.Int64Counter
	slowClients metric.Int64Counter
}

func newMetrics(connections *atomic.Int64) (*instrumentMetrics, error) {
	meter := otel.Meter("trip-service")
	instruments := &instrumentMetrics{}
	var err error
	if instruments.messages, err = meter.Int64Counter("tripgo.ws.messages.sent"); err != nil {
		return nil, fmt.Errorf("create WebSocket messages counter: %w", err)
	}
	if instruments.slowClients, err = meter.Int64Counter("tripgo.ws.slow_clients"); err != nil {
		return nil, fmt.Errorf("create WebSocket slow clients counter: %w", err)
	}
	if _, err := meter.Int64ObservableGauge(
		"tripgo.ws.connections",
		metric.WithInt64Callback(func(ctx context.Context, observer metric.Int64Observer) error {
			observer.Observe(connections.Load())
			return nil
		}),
	); err != nil {
		return nil, fmt.Errorf("create WebSocket connections gauge: %w", err)
	}
	return instruments, nil
}

func (m *instrumentMetrics) messageSent(ctx context.Context, result string) {
	m.messages.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (m *instrumentMetrics) slowClient(ctx context.Context) {
	m.slowClients.Add(ctx, 1)
}
