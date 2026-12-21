package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const testTopic = "topic"

func TestNewConsumerRequiresPositiveParallelism(t *testing.T) {
	for _, parallelism := range []int{0, -1} {
		if _, err := NewConsumer([]string{"localhost:9092"}, testTopic, "group", parallelism, time.Second, slog.Default()); err == nil {
			t.Errorf("NewConsumer() with parallelism %d expected error", parallelism)
		}
	}
}

func TestPartitionQueueDrainsInOrderAfterStop(t *testing.T) {
	queue := newPartitionQueue(2)
	if err := queue.Enqueue(context.Background(), Message{Offset: 4}); err != nil {
		t.Fatalf("enqueue first message: %v", err)
	}
	if err := queue.Enqueue(context.Background(), Message{Offset: 5}); err != nil {
		t.Fatalf("enqueue second message: %v", err)
	}
	queue.Stop()

	for _, want := range []int64{4, 5} {
		message, ok := queue.Next(context.Background())
		if !ok {
			t.Fatal("queue stopped before draining messages")
		}
		if message.Offset != want {
			t.Fatalf("queued offset = %d, want %d", message.Offset, want)
		}
	}
	if _, ok := queue.Next(context.Background()); ok {
		t.Fatal("queue returned a message after it was drained")
	}
}

func TestPartitionQueueDoesNotReturnPendingMessagesAfterCancellation(t *testing.T) {
	queue := newPartitionQueue(1)
	if err := queue.Enqueue(context.Background(), Message{Offset: 4}); err != nil {
		t.Fatalf("enqueue message: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, ok := queue.Next(ctx); ok {
		t.Fatal("queue returned a pending message after cancellation")
	}
}

func TestPartitionQueueBoundsPendingMessages(t *testing.T) {
	queue := newPartitionQueue(1)
	if err := queue.Enqueue(context.Background(), Message{Offset: 4}); err != nil {
		t.Fatalf("enqueue first message: %v", err)
	}
	if err := queue.Enqueue(context.Background(), Message{Offset: 5}); !errors.Is(err, errQueueFull) {
		t.Fatalf("enqueue beyond capacity error = %v, want errQueueFull", err)
	}
	if got := len(queue.messages); got != 1 {
		t.Fatalf("queued messages = %d, want queue capacity 1", got)
	}
}

func TestConsumerRetriesFetchFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	message := Message{Topic: testTopic, Partition: 0, Offset: 3}
	client := newTestConsumerClient(
		fetchBatch{errors: []kgo.FetchError{{Topic: testTopic, Partition: 0, Err: errors.New("temporary broker failure")}}},
		fetchBatch{messages: []Message{message}},
	)
	consumer := newTestConsumer(client, 1)
	handled := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- consumer.Run(ctx, func(context.Context, Message) error {
			close(handled)
			return nil
		}, nil)
	}()
	select {
	case <-handled:
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not recover from temporary fetch failure")
	}
	select {
	case committed := <-client.committed:
		if committed.Offset != message.Offset {
			t.Fatalf("committed offset = %d, want %d", committed.Offset, message.Offset)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not commit recovered message")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() after context cancellation = %v, want nil", err)
	}
}

func TestConsumerPausesOnlyPartitionWithFullQueue(t *testing.T) {
	client := newTestConsumerClient(fetchBatch{messages: []Message{
		{Topic: testTopic, Partition: 0, Offset: 1},
		{Topic: testTopic, Partition: 0, Offset: 2},
		{Topic: testTopic, Partition: 0, Offset: 3},
		{Topic: testTopic, Partition: 0, Offset: 4},
		{Topic: testTopic, Partition: 1, Offset: 1},
	}})
	consumer := newTestConsumer(client, 2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondPartitionStarted := make(chan struct{})
	partitionZero := make(chan int64, 4)
	done := make(chan error, 1)
	go func() {
		done <- consumer.Run(ctx, func(_ context.Context, message Message) error {
			if message.Partition == 1 {
				close(secondPartitionStarted)
			} else {
				partitionZero <- message.Offset
				if message.Offset == 1 {
					close(firstStarted)
					<-releaseFirst
				}
			}
			return nil
		}, nil)
	}()

	select {
	case <-firstStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("partition 0 worker did not start")
	}
	select {
	case partition := <-client.paused:
		if partition != 0 {
			t.Fatalf("paused partition = %d, want 0", partition)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("full partition queue was not paused")
	}
	select {
	case <-secondPartitionStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("partition 1 stopped while partition 0 was paused")
	}

	close(releaseFirst)
	select {
	case partition := <-client.resumed:
		if partition != 0 {
			t.Fatalf("resumed partition = %d, want 0", partition)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("partition 0 was not resumed after its queue drained")
	}

	for _, want := range []int64{1, 2, 3, 4} {
		select {
		case got := <-partitionZero:
			if got != want {
				t.Fatalf("partition 0 processed offset %d, want %d", got, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("partition 0 did not process offset %d", want)
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() after context cancellation = %v, want nil", err)
	}
}

func TestConsumerForceStopCancelsActiveHandler(t *testing.T) {
	client := newTestConsumerClient(fetchBatch{messages: []Message{{Topic: testTopic, Partition: 0, Offset: 3}}})
	consumer := newTestConsumer(client, 1)
	started := make(chan struct{})
	canceled := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- consumer.Run(context.Background(), func(ctx context.Context, _ Message) error {
			close(started)
			<-ctx.Done()
			close(canceled)
			return ctx.Err()
		}, nil)
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not start active handler")
	}
	consumer.ForceStop()
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("ForceStop did not cancel active handler")
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Run() error = nil, want handler cancellation error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not wait for worker cleanup")
	}
}

func TestConsumerCancellationInterruptsFetchBackoff(t *testing.T) {
	client := newTestConsumerClient(fetchBatch{errors: []kgo.FetchError{{Topic: testTopic, Partition: 0, Err: errors.New("temporary broker failure")}}})
	consumer := newTestConsumer(client, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx, func(context.Context, Message) error { return nil }, nil) }()
	select {
	case <-client.polled:
		cancel()
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not poll")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() after context cancellation = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not interrupt fetch backoff")
	}
}

func newTestConsumer(reader consumerReader, parallelism int) *Consumer {
	return &Consumer{
		reader:         reader,
		topic:          testTopic,
		limit:          parallelism,
		requestTimeout: time.Second,
		logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

type testConsumerClient struct {
	batches   chan fetchBatch
	polled    chan struct{}
	committed chan Message
	paused    chan int32
	resumed   chan int32
}

func newTestConsumerClient(batches ...fetchBatch) *testConsumerClient {
	result := &testConsumerClient{
		batches:   make(chan fetchBatch, len(batches)),
		polled:    make(chan struct{}, 10),
		committed: make(chan Message, 20),
		paused:    make(chan int32, 10),
		resumed:   make(chan int32, 10),
	}
	for _, batch := range batches {
		result.batches <- batch
	}
	return result
}

func (c *testConsumerClient) PollFetches(ctx context.Context) fetchBatch {
	select {
	case c.polled <- struct{}{}:
	default:
	}
	select {
	case batch := <-c.batches:
		return batch
	case <-ctx.Done():
		return fetchBatch{errors: []kgo.FetchError{{Err: ctx.Err()}}}
	}
}

func (c *testConsumerClient) PauseFetchPartition(_ string, partition int32) {
	c.paused <- partition
}

func (c *testConsumerClient) ResumeFetchPartition(_ string, partition int32) {
	c.resumed <- partition
}

func (c *testConsumerClient) CommitRecord(_ context.Context, message Message) error {
	c.committed <- message
	return nil
}

func (*testConsumerClient) Close() error { return nil }

var _ consumerReader = (*testConsumerClient)(nil)
