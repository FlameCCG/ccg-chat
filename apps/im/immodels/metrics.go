package immodels

import "github.com/zeromicro/go-zero/core/metric"

var (
	mongoTransactionDuration = metric.NewHistogramVec(&metric.HistogramVecOpts{
		Namespace: "ccg", Subsystem: "im_mongo", Name: "transaction_duration_ms",
		Help: "IM Mongo transaction latency.", Labels: []string{"operation", "result"},
		Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000},
	})
	mongoTransactionRetry = metric.NewCounterVec(&metric.CounterVecOpts{
		Namespace: "ccg", Subsystem: "im_mongo", Name: "transaction_retry_total",
		Help: "Mongo driver transaction callback retries.", Labels: []string{"operation"},
	})
)
