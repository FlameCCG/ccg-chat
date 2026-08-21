package gateway

import "github.com/zeromicro/go-zero/core/metric"

var (
	persistedLatency = metric.NewHistogramVec(&metric.HistogramVecOpts{
		Namespace: "ccg", Subsystem: "im", Name: "persisted_latency_ms",
		Help: "Message latency through durable persistence and outbox delivery.", Labels: []string{"chat_type"},
		Buckets: []float64{5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000},
	})
	deliveredLatency = metric.NewHistogramVec(&metric.HistogramVecOpts{
		Namespace: "ccg", Subsystem: "im", Name: "delivered_latency_ms",
		Help: "Message latency through local gateway enqueue.", Labels: []string{"chat_type"},
		Buckets: []float64{5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000},
	})
	groupFanoutDuration = metric.NewHistogramVec(&metric.HistogramVecOpts{
		Namespace: "ccg", Subsystem: "im", Name: "group_fanout_duration_ms",
		Help: "Duration of local group fanout traversal.", Labels: []string{},
		Buckets: []float64{1, 2, 5, 10, 25, 50, 100, 250, 500},
	})
)
