package kafkax

import (
	"context"
	"errors"
	"testing"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type recordingWriter struct {
	messages []kafka.Message
	err      error
}

func (w *recordingWriter) WriteMessages(_ context.Context, messages ...kafka.Message) error {
	w.messages = append(w.messages, messages...)
	return w.err
}

func TestProducerPublish(t *testing.T) {
	t.Parallel()

	writer := &recordingWriter{}
	producer := &Producer{
		topic:      "im.chat.command.v1",
		propagator: propagation.TraceContext{},
		writer:     writer,
	}
	spanContext := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1},
		SpanID:     trace.SpanID{2},
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), spanContext)

	if err := producer.Publish(ctx, "conversation-1", []byte("payload")); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}
	if len(writer.messages) != 1 {
		t.Fatalf("messages = %d, want 1", len(writer.messages))
	}
	message := writer.messages[0]
	if got := string(message.Key); got != "conversation-1" {
		t.Fatalf("key = %q", got)
	}
	if producer.topic != "im.chat.command.v1" {
		t.Fatalf("topic = %q", producer.topic)
	}
	var traceParent string
	for _, header := range message.Headers {
		if header.Key == "Traceparent" {
			traceParent = string(header.Value)
		}
	}
	if traceParent == "" {
		t.Fatal("traceparent header was not injected")
	}
}

func TestProducerPublishRequiresBusinessKey(t *testing.T) {
	t.Parallel()

	producer := &Producer{writer: &recordingWriter{}, propagator: propagation.TraceContext{}}
	if err := producer.Publish(context.Background(), "", nil); !errors.Is(err, ErrMissingKey) {
		t.Fatalf("Publish() error = %v, want %v", err, ErrMissingKey)
	}
}
