package websocket

import (
	"math"
	"time"
)

const (
	defaultMaxConnectionIdle      = time.Duration(math.MaxInt64)
	defaultAckTimeout             = 10 * time.Second
	defaultConcurrency            = 10
	defaultReadLimit              = 64 * 1024
	defaultReadTimeout            = 60 * time.Second
	defaultWriteTimeout           = 3 * time.Second
	defaultActivityNotifyInterval = time.Minute
	defaultSessionRefreshInterval = 30 * time.Second
	defaultMaxPendingMessages     = 256
	defaultMessageQueueSize       = 256
	defaultOutboundQueueSize      = 128
	defaultOutboundQueueBytes     = 1 << 20
	defaultHTTPReadHeaderTimeout  = 10 * time.Second
	defaultHTTPReadTimeout        = 60 * time.Second
	defaultHTTPWriteTimeout       = 60 * time.Second
	defaultHTTPIdleTimeout        = 120 * time.Second
)
