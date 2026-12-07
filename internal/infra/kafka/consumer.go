package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

const (
	initialFetchBackoff = 250 * time.Millisecond
	maxFetchBackoff     = 5 * time.Second
)

type Handler func(context.Context, Message) error
type FailureHandler func(context.Context, Message, error) error

type consumerReader interface {
	FetchMessage(context.Context) (Message, error)
	CommitMessages(context.Context, ...Message) error
	Stats() kafkago.ReaderStats
	Close() error
}

type Consumer struct {
	reader         consumerReader
	limit          int
	requestTimeout time.Duration
	logger         *slog.Logger
	forceMu        sync.Mutex
	forceCancel    context.CancelFunc
	metrics        interface {
		ConsumerLag(context.Context, int64)
	}
}

func NewConsumer(
	brokers []string,
	topic, group string,
	parallelism int,
	requestTimeout time.Duration,
	metrics interface {
		ConsumerLag(context.Context, int64)
	},
	logger *slog.Logger,
) (*Consumer, error) {
	if parallelism <= 0 {
		return nil, fmt.Errorf("consumer parallelism must be positive")
	}
	if requestTimeout <= 0 {
		return nil, fmt.Errorf("broker request timeout must be positive")
	}
	if metrics == nil {
		return nil, fmt.Errorf("consumer metrics are required")
	}
	if logger == nil {
		return nil, fmt.Errorf("consumer logger is required")
	}
	return &Consumer{reader: kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        group,
		CommitInterval: 0,
	}), limit: parallelism, requestTimeout: requestTimeout, logger: logger, metrics: metrics}, nil
}

func (c *Consumer) Run(ctx context.Context, handle Handler, onFailure FailureHandler) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()
	c.setForceCancel(cancelWork)
	defer c.setForceCancel(nil)

	var (
		mu       sync.Mutex
		queues   = make(map[int]*partitionQueue)
		workers  sync.WaitGroup
		runErr   error
		errOnce  sync.Once
		parallel = make(chan struct{}, c.limit)
	)
	fetchBackoff := initialFetchBackoff
	fail := func(err error) {
		errOnce.Do(func() {
			mu.Lock()
			runErr = err
			mu.Unlock()
			cancel()
			cancelWork()
		})
	}

fetchLoop:
	for {
		message, err := c.reader.FetchMessage(runCtx)
		if err != nil {
			if runCtx.Err() != nil {
				break
			}
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) {
				fail(fmt.Errorf("fetch Kafka message: %w", err))
				break
			}
			c.logger.WarnContext(runCtx, "fetch Kafka message failed; retrying",
				"error", err,
				"retry_in_ms", fetchBackoff.Milliseconds(),
			)
			timer := time.NewTimer(fetchBackoff)
			select {
			case <-timer.C:
			case <-runCtx.Done():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				break fetchLoop
			}
			fetchBackoff = min(fetchBackoff*2, maxFetchBackoff)
			continue
		}
		fetchBackoff = initialFetchBackoff
		c.metrics.ConsumerLag(runCtx, c.reader.Stats().Lag)

		mu.Lock()
		queue := queues[message.Partition]
		if queue == nil {
			queue = newPartitionQueue(c.limit)
			queues[message.Partition] = queue
			workers.Add(1)
			go c.processPartition(runCtx, workCtx, queue, parallel, handle, onFailure, fail, &workers)
		}
		mu.Unlock()
		if err := queue.Enqueue(runCtx, message); err != nil {
			if runCtx.Err() == nil {
				fail(fmt.Errorf("queue Kafka message: %w", err))
			}
			break
		}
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
	workCtx context.Context,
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
		err := c.processMessage(workCtx, message, handle, onFailure)
		if err != nil {
			<-parallel
			fail(err)
			return
		}
		<-parallel
	}
}

func (c *Consumer) ForceStop() {
	c.forceMu.Lock()
	cancel := c.forceCancel
	c.forceMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *Consumer) setForceCancel(cancel context.CancelFunc) {
	c.forceMu.Lock()
	c.forceCancel = cancel
	c.forceMu.Unlock()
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
	commitCtx, cancel := context.WithTimeout(messageCtx, c.requestTimeout)
	defer cancel()
	if err := c.reader.CommitMessages(commitCtx, message); err != nil {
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
	space    chan struct{}
	capacity int
	stopped  bool
}

func newPartitionQueue(capacity int) *partitionQueue {
	return &partitionQueue{
		notify:   make(chan struct{}, 1),
		space:    make(chan struct{}, 1),
		capacity: capacity,
	}
}

func (q *partitionQueue) Enqueue(ctx context.Context, message Message) error {
	for {
		q.mu.Lock()
		if q.stopped {
			q.mu.Unlock()
			return io.ErrClosedPipe
		}
		if len(q.messages) < q.capacity {
			q.messages = append(q.messages, message)
			q.mu.Unlock()
			select {
			case q.notify <- struct{}{}:
			default:
			}
			return nil
		}
		q.mu.Unlock()
		select {
		case <-q.space:
		case <-ctx.Done():
			return ctx.Err()
		}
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
	select {
	case q.space <- struct{}{}:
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
			select {
			case q.space <- struct{}{}:
			default:
			}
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
