package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"

	kafkago "github.com/segmentio/kafka-go"
)

type Handler func(context.Context, Message) error
type FailureHandler func(context.Context, Message, error) error

type Consumer struct {
	reader  *kafkago.Reader
	limit   int
	metrics interface {
		ConsumerLag(context.Context, int64)
	}
}

func NewConsumer(
	brokers []string,
	topic, group string,
	parallelism int,
	metrics interface {
		ConsumerLag(context.Context, int64)
	},
) (*Consumer, error) {
	if parallelism <= 0 {
		return nil, fmt.Errorf("consumer parallelism must be positive")
	}
	if metrics == nil {
		return nil, fmt.Errorf("consumer metrics are required")
	}
	return &Consumer{reader: kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        group,
		CommitInterval: 0,
	}), limit: parallelism, metrics: metrics}, nil
}

func (c *Consumer) Run(ctx context.Context, handle Handler, onFailure FailureHandler) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu       sync.Mutex
		queues   = make(map[int]*partitionQueue)
		workers  sync.WaitGroup
		runErr   error
		errOnce  sync.Once
		parallel = make(chan struct{}, c.limit)
	)
	fail := func(err error) {
		errOnce.Do(func() {
			mu.Lock()
			runErr = err
			mu.Unlock()
			cancel()
		})
	}

	for {
		message, err := c.reader.FetchMessage(runCtx)
		if err != nil {
			if runCtx.Err() == nil {
				fail(fmt.Errorf("fetch Kafka message: %w", err))
			}
			break
		}
		c.metrics.ConsumerLag(runCtx, c.reader.Stats().Lag)

		mu.Lock()
		queue := queues[message.Partition]
		if queue == nil {
			queue = newPartitionQueue()
			queues[message.Partition] = queue
			workers.Add(1)
			go c.processPartition(runCtx, queue, parallel, handle, onFailure, fail, &workers)
		}
		mu.Unlock()
		queue.Enqueue(message)
	}

	mu.Lock()
	for _, queue := range queues {
		queue.Stop()
	}
	mu.Unlock()
	workers.Wait()

	mu.Lock()
	defer mu.Unlock()
	return runErr
}

func (c *Consumer) processPartition(
	ctx context.Context,
	queue *partitionQueue,
	parallel chan struct{},
	handle Handler,
	onFailure FailureHandler,
	fail func(error),
	workers *sync.WaitGroup,
) {
	defer workers.Done()

	for {
		message, ok := queue.Next(ctx)
		if !ok {
			return
		}

		select {
		case parallel <- struct{}{}:
		case <-ctx.Done():
			return
		}
		if ctx.Err() != nil {
			<-parallel
			return
		}
		err := c.processMessage(context.WithoutCancel(ctx), message, handle, onFailure)
		if err != nil {
			<-parallel
			fail(err)
			return
		}
		<-parallel
	}
}

func (c *Consumer) processMessage(
	ctx context.Context,
	message Message,
	handle Handler,
	onFailure FailureHandler,
) error {
	messageCtx, span := startConsumeSpan(ctx, message)
	defer span.End()

	if err := handle(messageCtx, message); err != nil {
		if onFailure == nil {
			recordConsumeError(span, err)
			return fmt.Errorf("process Kafka message: %w", err)
		}
		if dlqErr := onFailure(messageCtx, message, err); dlqErr != nil {
			recordConsumeError(span, dlqErr)
			return errors.Join(fmt.Errorf("process Kafka message: %w", err), fmt.Errorf("publish to DLQ: %w", dlqErr))
		}
	}
	if err := c.reader.CommitMessages(messageCtx, message); err != nil {
		recordConsumeError(span, err)
		return fmt.Errorf("commit Kafka message offset: %w", err)
	}
	c.metrics.ConsumerLag(messageCtx, c.reader.Stats().Lag)
	return nil
}

func (c *Consumer) Close() error {
	if err := c.reader.Close(); err != nil {
		return fmt.Errorf("close Kafka consumer: %w", err)
	}
	return nil
}

type partitionQueue struct {
	mu       sync.Mutex
	messages []Message
	notify   chan struct{}
	stopped  bool
}

func newPartitionQueue() *partitionQueue {
	return &partitionQueue{notify: make(chan struct{}, 1)}
}

func (q *partitionQueue) Enqueue(message Message) {
	q.mu.Lock()
	q.messages = append(q.messages, message)
	q.mu.Unlock()
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

func (q *partitionQueue) Stop() {
	q.mu.Lock()
	q.stopped = true
	q.mu.Unlock()
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

func (q *partitionQueue) Next(ctx context.Context) (Message, bool) {
	for {
		if ctx.Err() != nil {
			return Message{}, false
		}
		q.mu.Lock()
		if len(q.messages) > 0 {
			if ctx.Err() != nil {
				q.mu.Unlock()
				return Message{}, false
			}
			message := q.messages[0]
			q.messages[0] = Message{}
			q.messages = q.messages[1:]
			q.mu.Unlock()
			return message, true
		}
		stopped := q.stopped
		q.mu.Unlock()
		if stopped {
			return Message{}, false
		}
		select {
		case <-q.notify:
		case <-ctx.Done():
			return Message{}, false
		}
	}
}
