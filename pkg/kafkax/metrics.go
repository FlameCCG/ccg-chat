package kafkax

import "github.com/zeromicro/go-zero/core/metric"

var (
	kafkaPublishTotal = metric.NewCounterVec(&metric.CounterVecOpts{
		Namespace: "ccg", Subsystem: "kafka", Name: "publish_total",
		Help: "Kafka publish attempts by topic and result.", Labels: []string{"topic", "result"},
	})
	kafkaPublishDuration = metric.NewHistogramVec(&metric.HistogramVecOpts{
		Namespace: "ccg", Subsystem: "kafka", Name: "publish_duration_ms",
		Help: "Synchronous Kafka publish latency in milliseconds.", Labels: []string{"topic"},
		Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000},
	})
	kafkaConsumerRetryTotal = metric.NewCounterVec(&metric.CounterVecOpts{
		Namespace: "ccg", Subsystem: "kafka", Name: "consumer_retry_total",
		Help: "Kafka handler retries by topic.", Labels: []string{"topic"},
	})
	kafkaDeadLetterTotal = metric.NewCounterVec(&metric.CounterVecOpts{
		Namespace: "ccg", Subsystem: "kafka", Name: "dead_letter_total",
		Help: "Records successfully published to a dead-letter topic.", Labels: []string{"topic"},
	})
	kafkaCommitTotal = metric.NewCounterVec(&metric.CounterVecOpts{
		Namespace: "ccg", Subsystem: "kafka", Name: "commit_total",
		Help: "Synchronously committed Kafka offsets.", Labels: []string{"topic"},
	})
	kafkaPartitionLag = metric.NewGaugeVec(&metric.GaugeVecOpts{
		Namespace: "ccg", Subsystem: "kafka", Name: "partition_lag",
		Help: "Consumer lag for the currently processed partition.", Labels: []string{"group", "topic", "partition"},
	})
)
