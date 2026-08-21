package kafkax

import (
	"context"
	"net/http"
	"strings"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/propagation"
)

func injectTraceHeaders(ctx context.Context, propagator propagation.TextMapPropagator, headers []kafka.Header) []kafka.Header {
	carrier := propagation.HeaderCarrier(http.Header{})
	propagator.Inject(ctx, carrier)

	result := make([]kafka.Header, 0, len(headers)+len(carrier))
	for key, values := range carrier {
		for _, value := range values {
			result = append(result, kafka.Header{Key: key, Value: []byte(value)})
		}
	}
	for _, header := range headers {
		if strings.TrimSpace(header.Key) == "" {
			continue
		}
		result = append(result, kafka.Header{Key: header.Key, Value: append([]byte(nil), header.Value...)})
	}
	return result
}

func extractTraceContext(ctx context.Context, propagator propagation.TextMapPropagator, headers []kafka.Header) context.Context {
	carrier := propagation.HeaderCarrier(http.Header{})
	for _, header := range headers {
		if strings.TrimSpace(header.Key) == "" {
			continue
		}
		http.Header(carrier).Add(header.Key, string(header.Value))
	}
	return propagator.Extract(ctx, carrier)
}
