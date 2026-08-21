package kafkax

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

var (
	ErrMissingBrokers = errors.New("kafka brokers are required")
	ErrMissingTopic   = errors.New("kafka topic is required")
	ErrMissingKey     = errors.New("kafka business key is required")
)

type ProducerConfig struct {
	Brokers    []string
	Topic      string
	Timeout    time.Duration
	Propagator propagation.TextMapPropagator
}

type messageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
}

type writerCloser interface {
	Close() error
}

type Producer struct {
	topic      string
	timeout    time.Duration
	propagator propagation.TextMapPropagator
	writer     messageWriter
	async      bool
}

func NewProducer(config ProducerConfig) (*Producer, error) {
	if len(config.Brokers) == 0 {
		return nil, ErrMissingBrokers
	}
	if strings.TrimSpace(config.Topic) == "" {
		return nil, ErrMissingTopic
	}
	if config.Timeout <= 0 {
		config.Timeout = 5 * time.Second
	}
	if config.Propagator == nil {
		config.Propagator = otel.GetTextMapPropagator()
	}

	return &Producer{
		topic:      config.Topic,
		timeout:    config.Timeout,
		propagator: config.Propagator,
		async:      true,
		writer: &kafka.Writer{
			Addr:         kafka.TCP(config.Brokers...),
			Topic:        config.Topic,
			Balancer:     &kafka.Hash{},
			RequiredAcks: kafka.RequireOne,
			Async:        true,
			MaxAttempts:  10,
			WriteTimeout: config.Timeout,
			BatchTimeout: 1 * time.Millisecond,
			BatchSize:    100,
		},
	}, nil
}

func (p *Producer) Publish(ctx context.Context, key string, value []byte, headers ...kafka.Header) error {
	if p == nil || p.writer == nil {
		return errors.New("kafka producer is not initialized")
	}
	if strings.TrimSpace(key) == "" {
		return ErrMissingKey
	}
	if ctx == nil {
		return errors.New("kafka publish context is nil")
	}

	writeCtx := ctx
	if !p.async && p.timeout > 0 {
		var cancel context.CancelFunc
		writeCtx, cancel = context.WithTimeout(ctx, p.timeout)
		defer cancel()
	} else if p.async {
		writeCtx = context.Background()
	}

	started := time.Now()
	err := p.writer.WriteMessages(writeCtx, kafka.Message{
		Key:     []byte(key),
		Value:   append([]byte(nil), value...),
		Headers: injectTraceHeaders(ctx, p.propagator, headers),
		Time:    time.Now(),
	})
	kafkaPublishDuration.Observe(time.Since(started).Milliseconds(), p.topic)
	result := "success"
	if err != nil {
		result = "error"
	}
	kafkaPublishTotal.Inc(p.topic, result)
	return err
}

func (p *Producer) PublishJSON(ctx context.Context, key string, value any, headers ...kafka.Header) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return p.Publish(ctx, key, data, headers...)
}

func (p *Producer) Close() error {
	if p == nil || p.writer == nil {
		return nil
	}
	if closer, ok := p.writer.(writerCloser); ok {
		return closer.Close()
	}
	return nil
}
