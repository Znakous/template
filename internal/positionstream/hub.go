package positionstream

import (
	"errors"
	"sync"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/model"
)

const subscriberBufferSize = 16

var ErrClosed = errors.New("position stream hub is closed")

type Hub struct {
	mu          sync.Mutex
	subscribers map[uuid.UUID]map[*Subscription]struct{}
	closed      bool
}

type Subscription struct {
	hub       *Hub
	tripID    uuid.UUID
	positions chan model.TripPosition
	done      chan struct{}
	closed    bool
}

func New() *Hub {
	return &Hub{subscribers: make(map[uuid.UUID]map[*Subscription]struct{})}
}

func (h *Hub) Subscribe(tripID uuid.UUID) (*Subscription, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, ErrClosed
	}

	subscription := &Subscription{
		hub:       h,
		tripID:    tripID,
		positions: make(chan model.TripPosition, subscriberBufferSize),
		done:      make(chan struct{}),
	}
	if h.subscribers[tripID] == nil {
		h.subscribers[tripID] = make(map[*Subscription]struct{})
	}
	h.subscribers[tripID][subscription] = struct{}{}
	return subscription, nil
}

func (s *Subscription) Positions() <-chan model.TripPosition {
	return s.positions
}

func (s *Subscription) Done() <-chan struct{} {
	return s.done
}

func (s *Subscription) Close() {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	s.hub.removeLocked(s)
}

func (h *Hub) Publish(position model.TripPosition) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for subscription := range h.subscribers[position.TripID] {
		select {
		case subscription.positions <- position:
		default:
			h.removeLocked(subscription)
		}
	}
}

func (h *Hub) Finish(tripID uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for subscription := range h.subscribers[tripID] {
		h.removeLocked(subscription)
	}
}

func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	h.closed = true
	for _, subscribers := range h.subscribers {
		for subscription := range subscribers {
			h.removeLocked(subscription)
		}
	}
}

func (h *Hub) removeLocked(subscription *Subscription) {
	if subscription.closed {
		return
	}
	subscription.closed = true
	close(subscription.done)
	close(subscription.positions)
	delete(h.subscribers[subscription.tripID], subscription)
	if len(h.subscribers[subscription.tripID]) == 0 {
		delete(h.subscribers, subscription.tripID)
	}
}
