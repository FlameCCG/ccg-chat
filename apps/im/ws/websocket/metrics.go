package websocket

import "github.com/zeromicro/go-zero/core/metric"

var (
	wsConnections = metric.NewGaugeVec(&metric.GaugeVecOpts{
		Namespace: "ccg", Subsystem: "ws", Name: "connections",
		Help: "Active WebSocket connections.", Labels: []string{},
	})
	wsOutboundQueued = metric.NewGaugeVec(&metric.GaugeVecOpts{
		Namespace: "ccg", Subsystem: "ws", Name: "outbound_queue_messages",
		Help: "Serialized frames queued across connections.", Labels: []string{},
	})
	wsOutboundBytes = metric.NewGaugeVec(&metric.GaugeVecOpts{
		Namespace: "ccg", Subsystem: "ws", Name: "outbound_queue_bytes",
		Help: "Serialized bytes queued across connections.", Labels: []string{},
	})
	wsSlowConnections = metric.NewCounterVec(&metric.CounterVecOpts{
		Namespace: "ccg", Subsystem: "ws", Name: "slow_connection_total",
		Help: "Connections closed because of backpressure or write failure.", Labels: []string{"reason"},
	})
	wsFanoutSize = metric.NewHistogramVec(&metric.HistogramVecOpts{
		Namespace: "ccg", Subsystem: "ws", Name: "fanout_connections",
		Help: "Number of local connections traversed per send.", Labels: []string{},
		Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000, 10000},
	})
)
