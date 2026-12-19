package positionstream

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Znakous/template/internal/model"
)

func TestHubPublishesToEverySubscriberAndFinishesTrip(t *testing.T) {
	hub := New()
	tripID := uuid.New()
	first, err := hub.Subscribe(tripID)
	if err != nil {
		t.Fatal(err)
	}
	second, err := hub.Subscribe(tripID)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	defer second.Close()

	position := model.TripPosition{TripID: tripID, ID: 42}
	hub.Publish(position)
	for name, subscription := range map[string]*Subscription{"first": first, "second": second} {
		select {
		case got := <-subscription.Positions():
			if got.ID != position.ID {
				t.Errorf("%s subscriber got position %d, want %d", name, got.ID, position.ID)
			}
		case <-time.After(time.Second):
			t.Errorf("%s subscriber did not receive position", name)
		}
	}

	hub.Finish(tripID)
	select {
	case <-first.Done():
	default:
		t.Error("first subscription Done() remained open after finish")
	}
	for name, subscription := range map[string]*Subscription{"first": first, "second": second} {
		select {
		case _, ok := <-subscription.Positions():
			if ok {
				t.Errorf("%s subscription remained open after finish", name)
			}
		case <-time.After(time.Second):
			t.Errorf("%s subscription did not close after finish", name)
		}
	}
}

func TestHubClosesSlowSubscriberWhenBufferIsFull(t *testing.T) {
	hub := New()
	tripID := uuid.New()
	slow, err := hub.Subscribe(tripID)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()

	for id := range subscriberBufferSize + 1 {
		hub.Publish(model.TripPosition{TripID: tripID, ID: int64(id)})
	}

	count := 0
	for range slow.Positions() {
		count++
	}
	if count != subscriberBufferSize {
		t.Fatalf("buffered positions = %d, want %d before closing slow subscriber", count, subscriberBufferSize)
	}
}

func TestHubCloseClosesAllSubscriptionsAndRejectsNewOnes(t *testing.T) {
	hub := New()
	subscription, err := hub.Subscribe(uuid.New())
	if err != nil {
		t.Fatal(err)
	}
	hub.Close()
	hub.Close()
	subscription.Close()

	if _, ok := <-subscription.Positions(); ok {
		t.Fatal("subscription channel remained open after hub close")
	}
	if _, err := hub.Subscribe(uuid.New()); !errors.Is(err, ErrClosed) {
		t.Fatalf("Subscribe() error = %v, want %v", err, ErrClosed)
	}
}
