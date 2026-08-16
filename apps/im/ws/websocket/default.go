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
	defaultWriteTimeout           = 10 * time.Second
	defaultActivityNotifyInterval = time.Minute
	defaultMaxPendingMessages     = 256
	defaultMessageQueueSize       = 256
	defaultHTTPReadHeaderTimeout  = 10 * time.Second
	defaultHTTPReadTimeout        = 60 * time.Second
	defaultHTTPWriteTimeout       = 60 * time.Second
	defaultHTTPIdleTimeout        = 120 * time.Second
)
