package kafka

import (
	"context"
	"testing"
)

type consumerMetricsStub struct{}

func (consumerMetricsStub) ConsumerLag(context.Context, int64) {}

func TestNewConsumerRequiresPositiveParallelism(t *testing.T) {
	for _, parallelism := range []int{0, -1} {
		if _, err := NewConsumer([]string{"localhost:9092"}, "topic", "group", parallelism, consumerMetricsStub{}); err == nil {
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
		message, ok := queue.Next()
		if !ok {
			t.Fatal("queue stopped before draining messages")
		}
		if message.Offset != want {
			t.Fatalf("message offset = %d, want %d", message.Offset, want)
		}
	}
	if _, ok := queue.Next(); ok {
		t.Fatal("queue returned a message after it was drained")
	}
}
