package conversation

import "github.com/zeromicro/go-zero/core/metric"

var acceptedLatency = metric.NewHistogramVec(&metric.HistogramVecOpts{
	Namespace: "ccg", Subsystem: "im", Name: "accepted_latency_ms",
	Help: "Latency from WebSocket chat handling to synchronous Kafka acceptance.", Labels: []string{"chat_type"},
	Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000},
})
