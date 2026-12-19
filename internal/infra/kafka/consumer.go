package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	initialFetchBackoff = 250 * time.Millisecond
	maxFetchBackoff     = 5 * time.Second
	maxFetchBytes       = 50 << 20
	maxPartitionBytes   = 10 << 20
)

type Handler func(context.Context, Message) error
type FailureHandler func(context.Context, Message, error) error

type fetchBatch struct {
	messages []Message
	errors   []kgo.FetchError
}

type consumerReader interface {
	PollFetches(context.Context) fetchBatch
	PauseFetchPartition(string, int32)
	ResumeFetchPartition(string, int32)
	CommitRecord(context.Context, Message) error
	Close() error
}

type franzConsumerReader struct {
	client *kgo.Client
}

func newFranzConsumerReader(brokers []string, topic, group string) (*franzConsumerReader, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxBytes(maxFetchBytes),
		kgo.FetchMaxPartitionBytes(maxPartitionBytes),
	)
	if err != nil {
		return nil, fmt.Errorf("create franz-go consumer: %w", err)
	}
	return &franzConsumerReader{client: client}, nil
}

func (c *franzConsumerReader) PollFetches(ctx context.Context) fetchBatch {
	fetches := c.client.PollFetches(ctx)
	batch := fetchBatch{errors: fetches.Errors()}
	for _, record := range fetches.Records() {
		batch.messages = append(batch.messages, messageFromRecord(record))
	}
	return batch
}

func (c *franzConsumerReader) PauseFetchPartition(topic string, partition int32) {
	c.client.PauseFetchPartitions(map[string][]int32{topic: {partition}})
}

func (c *franzConsumerReader) ResumeFetchPartition(topic string, partition int32) {
	c.client.ResumeFetchPartitions(map[string][]int32{topic: {partition}})
}

func (c *franzConsumerReader) CommitRecord(ctx context.Context, message Message) error {
	if message.record == nil {
		return errors.New("Kafka message has no franz-go record to commit")
	}
	return c.client.CommitRecords(ctx, message.record)
}

func (c *franzConsumerReader) Close() error {
	c.client.Close()
	return nil
}

func NewConsumer(
	brokers []string,
	topic, group string,
	parallelism int,
	requestTimeout time.Duration,
	logger *slog.Logger,
) (*Consumer, error) {
	if parallelism <= 0 {
		return nil, fmt.Errorf("consumer parallelism must be positive")
	}
	if requestTimeout <= 0 {
		return nil, fmt.Errorf("broker request timeout must be positive")
	}
	if logger == nil {
		return nil, fmt.Errorf("logger is required")
	}
	reader, err := newFranzConsumerReader(brokers, topic, group)
	if err != nil {
		return nil, err
	}
	return &Consumer{
		reader:         reader,
		topic:          topic,
		limit:          parallelism,
		requestTimeout: requestTimeout,
		logger:         logger,
	}, nil
}

type Consumer struct {
	reader         consumerReader
	topic          string
	limit          int
	requestTimeout time.Duration
	logger         *slog.Logger
	forceMu        sync.Mutex
	forceCancel    context.CancelFunc
}

func (c *Consumer) Run(ctx context.Context, handle Handler, onFailure FailureHandler) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()
	c.setForceCancel(cancelWork)
	defer c.setForceCancel(nil)

	var (
		mu             sync.Mutex
		queues         = make(map[int]*partitionQueue)
		pending        = make(map[int][]Message)
		paused         = make(map[int]struct{})
		workers        sync.WaitGroup
		runErr         error
		errOnce        sync.Once
		parallel       = make(chan struct{}, c.limit)
		spaceAvailable = make(chan struct{}, 1)
		fetches        = make(chan fetchBatch, 1)
		fetcherDone    = make(chan struct{})
	)
	fail := func(err error) {
		errOnce.Do(func() {
			mu.Lock()
			runErr = err
			mu.Unlock()
			cancel()
			cancelWork()
		})
	}

	go c.poll(runCtx, fetches, fetcherDone)

	partitionQueue := func(partition int) *partitionQueue {
		queue := queues[partition]
		if queue == nil {
			queue = newPartitionQueue(c.limit)
			queues[partition] = queue
			workers.Add(1)
			queue.spaceAvailable = spaceAvailable
			go c.processPartition(runCtx, workCtx, queue, parallel, handle, onFailure, fail, &workers)
		}
		return queue
	}
	pausePartition := func(partition int) {
		if _, ok := paused[partition]; ok {
			return
		}
		c.reader.PauseFetchPartition(c.topic, int32(partition))
		paused[partition] = struct{}{}
	}
	flushPending := func() {
		for partition, messages := range pending {
			queue := partitionQueue(partition)
			index := 0
			for index < len(messages) && queue.Enqueue(runCtx, messages[index]) == nil {
				index++
			}
			if index == len(messages) {
				delete(pending, partition)
				if _, ok := paused[partition]; ok {
					c.reader.ResumeFetchPartition(c.topic, int32(partition))
					delete(paused, partition)
				}
			} else {
				pending[partition] = messages[index:]
			}
		}
	}
	enqueue := func(message Message) {
		queue := partitionQueue(message.Partition)
		if _, hasPending := pending[message.Partition]; hasPending {
			pending[message.Partition] = append(pending[message.Partition], message)
			pausePartition(message.Partition)
			return
		}
		if err := queue.Enqueue(runCtx, message); errors.Is(err, errQueueFull) {
			pending[message.Partition] = []Message{message}
			pausePartition(message.Partition)
		} else if err != nil && runCtx.Err() == nil {
			fail(fmt.Errorf("queue Kafka message: %w", err))
		}
	}

running:
	for {
		select {
		case batch := <-fetches:
			for _, fetchErr := range batch.errors {
				if fetchErr.Err == nil {
					continue
				}
				c.logger.WarnContext(runCtx, "Kafka fetch failed",
					"topic", fetchErr.Topic,
					"partition", fetchErr.Partition,
					"error", fetchErr.Err,
				)
			}
			for _, message := range batch.messages {
				enqueue(message)
			}
			flushPending()
		case <-spaceAvailable:
			flushPending()
		case <-runCtx.Done():
			break running
		}
	}

	for _, queue := range queues {
		queue.Stop()
	}
	<-fetcherDone
	workers.Wait()

	mu.Lock()
	defer mu.Unlock()
	return runErr
}

func (c *Consumer) poll(ctx context.Context, fetches chan<- fetchBatch, done chan<- struct{}) {
	defer close(done)
	backoff := initialFetchBackoff
	for {
		batch := c.reader.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		select {
		case fetches <- batch:
		case <-ctx.Done():
			return
		}
		if len(batch.errors) == 0 || len(batch.messages) > 0 {
			backoff = initialFetchBackoff
			continue
		}
		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return
		}
		backoff = min(backoff*2, maxFetchBackoff)
	}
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
		<-parallel
		if err != nil {
			fail(err)
			return
		}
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
	if err := c.reader.CommitRecord(commitCtx, message); err != nil {
		recordConsumeError(span, err)
		return fmt.Errorf("commit Kafka message offset: %w", err)
	}
	return nil
}

func (c *Consumer) Close() error {
	if err := c.reader.Close(); err != nil {
		return fmt.Errorf("close Kafka consumer: %w", err)
	}
	return nil
}

type partitionQueue struct {
	mu             sync.Mutex
	messages       []Message
	notify         chan struct{}
	spaceAvailable chan<- struct{}
	capacity       int
	stopped        bool
}

var errQueueFull = errors.New("partition queue is full")

func newPartitionQueue(capacity int) *partitionQueue {
	return &partitionQueue{notify: make(chan struct{}, 1), capacity: capacity}
}

func (q *partitionQueue) Enqueue(ctx context.Context, message Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.stopped {
		return io.ErrClosedPipe
	}
	if len(q.messages) >= q.capacity {
		return errQueueFull
	}
	q.messages = append(q.messages, message)
	select {
	case q.notify <- struct{}{}:
	default:
	}
	return nil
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
			select {
			case q.spaceAvailable <- struct{}{}:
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

func messageFromRecord(record *kgo.Record) Message {
	headers := make([]Header, len(record.Headers))
	for i, header := range record.Headers {
		headers[i] = Header{Key: header.Key, Value: header.Value}
	}
	return Message{
		Topic:     record.Topic,
		Partition: int(record.Partition),
		Offset:    record.Offset,
		Key:       record.Key,
		Value:     record.Value,
		Time:      record.Timestamp,
		Headers:   headers,
		record:    record,
	}
}
