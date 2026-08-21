package kafkax

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/propagation"
)

type recordingDeadLetterWriter struct {
	messages []kafka.Message
	err      error
}

func (w *recordingDeadLetterWriter) WriteMessages(_ context.Context, messages ...kafka.Message) error {
	w.messages = append(w.messages, messages...)
	return w.err
}

func TestConsumerProcessMessageRetries(t *testing.T) {
	t.Parallel()

	attempts := 0
	retried := int32(0)
	committed := int32(0)
	consumer := testConsumer(func(context.Context, Record) error {
		attempts++
		if attempts == 1 {
			return errors.New("temporary")
		}
		return nil
	})
	consumer.config.Hooks = ConsumerHooks{
		OnRetry: func(record Record, err error, delay time.Duration) {
			atomic.AddInt32(&retried, 1)
		},
		OnCommit: func(record Record) {
			atomic.AddInt32(&committed, 1)
		},
	}

	consumer.processMessage(context.Background(), kafka.Message{
		Topic: "im.chat.command.v1", Partition: 3, Offset: 41,
	})

	if attempts != 2 {
		t.Fatalf("attempts = %d, want 2", attempts)
	}
	if atomic.LoadInt32(&retried) != 1 {
		t.Fatalf("retried = %d, want 1", atomic.LoadInt32(&retried))
	}
	if atomic.LoadInt32(&committed) != 1 {
		t.Fatalf("committed = %d, want 1", atomic.LoadInt32(&committed))
	}
}

func TestConsumerProcessMessageDeadLettersPermanentError(t *testing.T) {
	t.Parallel()

	deadLetter := &recordingDeadLetterWriter{}
	deadLettered := int32(0)
	consumer := testConsumer(func(context.Context, Record) error {
		return Permanent(errors.New("invalid payload"))
	})
	consumer.deadLetter = deadLetter
	consumer.config.Hooks = ConsumerHooks{
		OnDeadLetter: func(record Record) {
			atomic.AddInt32(&deadLettered, 1)
		},
	}

	consumer.processMessage(context.Background(), kafka.Message{
		Topic: "im.chat.command.v1", Partition: 2, Offset: 7, Value: []byte("bad"),
	})

	if len(deadLetter.messages) != 1 {
		t.Fatalf("dead letter messages = %d, want 1", len(deadLetter.messages))
	}
	if deadLetter.messages[0].Topic != "im.chat.command.v1.dlq" {
		t.Fatalf("dead letter topic = %q", deadLetter.messages[0].Topic)
	}
	if atomic.LoadInt32(&deadLettered) != 1 {
		t.Fatalf("deadLettered = %d, want 1", atomic.LoadInt32(&deadLettered))
	}
}

func TestConsumerProcessMessageContextCanceled(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	attempts := 0
	consumer := testConsumer(func(context.Context, Record) error {
		attempts++
		cancel()
		return errors.New("temporary failure")
	})

	consumer.processMessage(ctx, kafka.Message{Topic: "im.chat.command.v1"})
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
}

func TestConsumerReady(t *testing.T) {
	t.Parallel()

	consumer := testConsumer(func(context.Context, Record) error { return nil })
	consumer.ready = make(chan struct{})

	select {
	case <-consumer.Ready():
		t.Fatal("Ready() should be open initially")
	default:
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately so Run returns
	_ = consumer.Run(ctx)

	select {
	case <-consumer.Ready():
	default:
		t.Fatal("Ready() should be closed after Run")
	}
}

func testConsumer(handler Handler) *Consumer {
	config := ConsumerConfig{
		DeadLetterTopics: map[string]string{"im.chat.command.v1": "im.chat.command.v1.dlq"},
		RetryMin:         time.Nanosecond,
		RetryMax:         time.Nanosecond,
		Propagator:       propagation.TraceContext{},
		Handler:          handler,
	}
	return &Consumer{
		config:     config,
		deadLetter: &recordingDeadLetterWriter{},
		ready:      make(chan struct{}),
	}
}
