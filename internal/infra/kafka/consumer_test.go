package kafka

import (
	"context"
	"testing"
)

func TestNewConsumerRequiresPositiveParallelism(t *testing.T) {
	for _, parallelism := range []int{0, -1} {
		if _, err := NewConsumer([]string{"localhost:9092"}, "topic", "group", parallelism, nil); err == nil {
			t.Errorf("NewConsumer() with parallelism %d expected error", parallelism)
		}
	}
}

func TestPartitionQueueDrainsInOrderAfterStop(t *testing.T) {
	queue := newPartitionQueue()
	queue.Enqueue(Message{Offset: 4})
	queue.Enqueue(Message{Offset: 5})
	queue.Stop()

	for _, want := range []int64{4, 5} {
		message, ok := queue.Next(context.Background())
		if !ok {
			t.Fatal("queue stopped before draining messages")
		}
		if message.Offset != want {
			t.Fatalf("message offset = %d, want %d", message.Offset, want)
		}
	}
	if _, ok := queue.Next(context.Background()); ok {
		t.Fatal("queue returned a message after it was drained")
	}
}

func TestPartitionQueueDoesNotReturnPendingMessagesAfterCancellation(t *testing.T) {
	queue := newPartitionQueue()
	queue.Enqueue(Message{Offset: 4})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, ok := queue.Next(ctx); ok {
		t.Fatal("queue returned a pending message after cancellation")
	}
}
