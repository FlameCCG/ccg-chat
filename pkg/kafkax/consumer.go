package kafkax

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

const defaultPartitionQueueCapacity = 256

type Record struct {
	Topic     string
	Partition int
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []kafka.Header
	Time      time.Time
}

type Handler func(ctx context.Context, record Record) error

type ConsumerHooks struct {
	OnRetry      func(record Record, err error, delay time.Duration)
	OnDeadLetter func(record Record)
	OnCommit     func(record Record)
}

type ConsumerConfig struct {
	Brokers          []string
	GroupID          string
	Topics           []string
	DeadLetterTopics map[string]string
	Concurrency      int
	QueueCapacity    int
	MinBytes         int
	MaxBytes         int
	MaxWait          time.Duration
	RetryMin         time.Duration
	RetryMax         time.Duration
	Propagator       propagation.TextMapPropagator
	Handler          Handler
	Hooks            ConsumerHooks
}

type deadLetterWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
}

type Consumer struct {
	config     ConsumerConfig
	readers    []*kafka.Reader
	deadLetter deadLetterWriter
	ready      chan struct{}
	readyOnce  sync.Once
}

func NewConsumer(config ConsumerConfig) (*Consumer, error) {
	if len(config.Brokers) == 0 {
		return nil, ErrMissingBrokers
	}
	if strings.TrimSpace(config.GroupID) == "" {
		return nil, errors.New("kafka consumer group id is required")
	}
	if len(config.Topics) == 0 {
		return nil, ErrMissingTopic
	}
	if config.Handler == nil {
		return nil, errors.New("kafka consumer handler is required")
	}
	for _, topic := range config.Topics {
		if strings.TrimSpace(topic) == "" {
			return nil, ErrMissingTopic
		}
		if strings.TrimSpace(config.DeadLetterTopics[topic]) == "" {
			return nil, fmt.Errorf("dead letter topic for %s is required", topic)
		}
	}
	applyConsumerDefaults(&config)

	var readers []*kafka.Reader
	for _, topic := range config.Topics {
		reader := kafka.NewReader(kafka.ReaderConfig{
			Brokers:        config.Brokers,
			GroupID:        config.GroupID,
			Topic:          topic,
			MinBytes:       1,
			MaxBytes:       10 << 20,
			MaxWait:        500 * time.Millisecond,
			CommitInterval: 1 * time.Second,
			QueueCapacity:  config.QueueCapacity,
			StartOffset:    kafka.FirstOffset,
		})
		readers = append(readers, reader)
	}

	return &Consumer{
		config:  config,
		readers: readers,
		deadLetter: &kafka.Writer{
			Addr:         kafka.TCP(config.Brokers...),
			Balancer:     &kafka.Hash{},
			RequiredAcks: kafka.RequireOne,
			Async:        false,
			MaxAttempts:  10,
			WriteTimeout: config.RetryMax,
			BatchSize:    100,
			BatchTimeout: 1 * time.Millisecond,
		},
		ready: make(chan struct{}),
	}, nil
}

func (c *Consumer) Ready() <-chan struct{} {
	return c.ready
}

func applyConsumerDefaults(config *ConsumerConfig) {
	if config.Concurrency <= 0 {
		config.Concurrency = 1
	}
	if config.QueueCapacity <= 0 {
		config.QueueCapacity = defaultPartitionQueueCapacity
	}
	if config.MinBytes <= 0 {
		config.MinBytes = 1
	}
	if config.MaxBytes <= 0 {
		config.MaxBytes = 1 << 20
	}
	if config.MaxWait <= 0 {
		config.MaxWait = 500 * time.Millisecond
	}
	if config.RetryMin <= 0 {
		config.RetryMin = 100 * time.Millisecond
	}
	if config.RetryMax <= 0 {
		config.RetryMax = 5 * time.Second
	}
	if config.RetryMax < config.RetryMin {
		config.RetryMax = config.RetryMin
	}
	if config.Propagator == nil {
		config.Propagator = otel.GetTextMapPropagator()
	}
}

func (c *Consumer) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("kafka consumer context is nil")
	}
	c.readyOnce.Do(func() { close(c.ready) })

	var wg sync.WaitGroup
	for _, r := range c.readers {
		reader := r
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.runReaderWorker(ctx, reader)
		}()
	}
	wg.Wait()
	return ctx.Err()
}

func (c *Consumer) runReaderWorker(ctx context.Context, reader *kafka.Reader) {
	statsTicker := time.NewTicker(2 * time.Second)
	defer statsTicker.Stop()

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-statsTicker.C:
				stats := reader.Stats()
				if stats.Topic != "" {
					kafkaPartitionLag.Set(float64(stats.Lag), c.config.GroupID, stats.Topic, stats.Partition)
				}
			}
		}
	}()

	for ctx.Err() == nil {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}

		c.processMessage(ctx, msg)
	}
}

func (c *Consumer) processMessage(ctx context.Context, msg kafka.Message) {
	record := recordFromMessage(msg)
	handlerCtx := extractTraceContext(ctx, c.config.Propagator, msg.Headers)

	delay := c.config.RetryMin
	for ctx.Err() == nil {
		err := c.config.Handler(handlerCtx, record)
		if err == nil {
			if c.config.Hooks.OnCommit != nil {
				c.config.Hooks.OnCommit(record)
			}
			kafkaCommitTotal.Inc(msg.Topic)
			break
		}
		if IsPermanent(err) {
			if dlErr := c.publishDeadLetter(ctx, msg, err); dlErr != nil {
				logx.Errorf("failed to publish to dead letter queue topic=%s partition=%d offset=%d: %v",
					msg.Topic, msg.Partition, msg.Offset, dlErr)
			}
			if c.config.Hooks.OnDeadLetter != nil {
				c.config.Hooks.OnDeadLetter(record)
			}
			kafkaDeadLetterTotal.Inc(msg.Topic)
			break
		}

		if !c.waitRetry(ctx, record, err, delay) {
			return
		}
		delay = nextBackoff(delay, c.config.RetryMax)
	}
}

func (c *Consumer) publishDeadLetter(ctx context.Context, message kafka.Message, cause error) error {
	topic := c.config.DeadLetterTopics[message.Topic]
	key := append([]byte(nil), message.Key...)
	if len(key) == 0 {
		key = []byte(message.Topic + ":" + strconv.Itoa(message.Partition) + ":" + strconv.FormatInt(message.Offset, 10))
	}
	headers := make([]kafka.Header, 0, len(message.Headers)+4)
	for _, header := range message.Headers {
		headers = append(headers, kafka.Header{Key: header.Key, Value: append([]byte(nil), header.Value...)})
	}
	headers = append(headers,
		kafka.Header{Key: "x-original-topic", Value: []byte(message.Topic)},
		kafka.Header{Key: "x-original-partition", Value: []byte(strconv.Itoa(message.Partition))},
		kafka.Header{Key: "x-original-offset", Value: []byte(strconv.FormatInt(message.Offset, 10))},
		kafka.Header{Key: "x-dead-letter-error", Value: []byte(limitErrorText(cause))},
	)
	return c.deadLetter.WriteMessages(ctx, kafka.Message{
		Topic:   topic,
		Key:     key,
		Value:   append([]byte(nil), message.Value...),
		Headers: headers,
		Time:    time.Now(),
	})
}

func (c *Consumer) waitRetry(ctx context.Context, record Record, err error, delay time.Duration) bool {
	kafkaConsumerRetryTotal.Inc(record.Topic)
	if c.config.Hooks.OnRetry != nil {
		c.config.Hooks.OnRetry(record, err, delay)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (c *Consumer) Close() error {
	if c == nil {
		return nil
	}
	var errs []error
	for _, r := range c.readers {
		if r != nil {
			errs = append(errs, r.Close())
		}
	}
	if closer, ok := c.deadLetter.(writerCloser); ok {
		errs = append(errs, closer.Close())
	}
	return errors.Join(errs...)
}

func recordFromMessage(message kafka.Message) Record {
	headers := make([]kafka.Header, 0, len(message.Headers))
	for _, header := range message.Headers {
		headers = append(headers, kafka.Header{Key: header.Key, Value: append([]byte(nil), header.Value...)})
	}
	return Record{
		Topic:     message.Topic,
		Partition: message.Partition,
		Offset:    message.Offset,
		Key:       append([]byte(nil), message.Key...),
		Value:     append([]byte(nil), message.Value...),
		Headers:   headers,
		Time:      message.Time,
	}
}

func nextBackoff(current, maximum time.Duration) time.Duration {
	if current >= maximum/2 {
		return maximum
	}
	return current * 2
}

func limitErrorText(err error) string {
	const maxLength = 512
	text := err.Error()
	if len(text) > maxLength {
		return text[:maxLength]
	}
	return text
}
