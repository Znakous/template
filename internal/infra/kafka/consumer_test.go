package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

func TestNewConsumerRequiresPositiveParallelism(t *testing.T) {
	for _, parallelism := range []int{0, -1} {
		if _, err := NewConsumer([]string{"localhost:9092"}, "topic", "group", parallelism, time.Second, nil, slog.Default()); err == nil {
			t.Errorf("NewConsumer() with parallelism %d expected error", parallelism)
		}
	}
}

func TestPartitionQueueDrainsInOrderAfterStop(t *testing.T) {
	queue := newPartitionQueue(2)
	if err := queue.Enqueue(context.Background(), Message{Offset: 4}); err != nil {
		t.Fatal(err)
	}
	if err := queue.Enqueue(context.Background(), Message{Offset: 5}); err != nil {
		t.Fatal(err)
	}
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
	queue := newPartitionQueue(1)
	if err := queue.Enqueue(context.Background(), Message{Offset: 4}); err != nil {
		t.Fatal(err)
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
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := queue.Enqueue(ctx, Message{Offset: 5}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Enqueue() error = %v, want context.Canceled", err)
	}
	if got := len(queue.messages); got != 1 {
		t.Fatalf("queued messages = %d, want queue capacity 1", got)
	}
}

func TestConsumerRetriesFetchFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	message := Message{Topic: "topic", Partition: 0, Offset: 3}
	reader := &testConsumerReader{
		fetchResults: []fetchResult{{err: errors.New("temporary broker failure")}, {message: message}},
		committed:    make(chan Message, 1),
	}
	metrics := &testConsumerMetrics{}
	consumer := &Consumer{
		reader: reader, limit: 1, requestTimeout: time.Second,
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)), metrics: metrics,
	}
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
	case committed := <-reader.committed:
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

func TestConsumerForceStopCancelsActiveHandler(t *testing.T) {
	reader := &testConsumerReader{
		fetchResults: []fetchResult{{message: Message{Topic: "topic", Partition: 0, Offset: 3}}},
		committed:    make(chan Message, 1),
	}
	consumer := &Consumer{
		reader: reader, limit: 1, requestTimeout: time.Second,
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)), metrics: &testConsumerMetrics{},
	}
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
	reader := &testConsumerReader{
		fetchResults: []fetchResult{{err: errors.New("temporary broker failure")}},
		fetchErrors:  make(chan struct{}, 1),
		committed:    make(chan Message, 1),
	}
	consumer := &Consumer{
		reader: reader, limit: 1, requestTimeout: time.Second,
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)), metrics: &testConsumerMetrics{},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx, func(context.Context, Message) error { return nil }, nil) }()
	select {
	case <-reader.fetchErrors:
		cancel()
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not attempt fetch")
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

type fetchResult struct {
	message Message
	err     error
}

type testConsumerReader struct {
	mu           sync.Mutex
	fetchResults []fetchResult
	fetchErrors  chan struct{}
	committed    chan Message
}

func (r *testConsumerReader) FetchMessage(ctx context.Context) (Message, error) {
	r.mu.Lock()
	if len(r.fetchResults) > 0 {
		result := r.fetchResults[0]
		r.fetchResults = r.fetchResults[1:]
		r.mu.Unlock()
		if result.err != nil && r.fetchErrors != nil {
			select {
			case r.fetchErrors <- struct{}{}:
			default:
			}
		}
		return result.message, result.err
	}
	r.mu.Unlock()
	<-ctx.Done()
	return Message{}, ctx.Err()
}

func (r *testConsumerReader) CommitMessages(_ context.Context, messages ...Message) error {
	for _, message := range messages {
		r.committed <- message
	}
	return nil
}

func (*testConsumerReader) Stats() kafkago.ReaderStats { return kafkago.ReaderStats{} }

func (*testConsumerReader) Close() error { return nil }

type testConsumerMetrics struct{}

func (*testConsumerMetrics) ConsumerLag(context.Context, int64) {}
