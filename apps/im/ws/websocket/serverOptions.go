package websocket

import (
	"time"
)

type ServerOptions func(opt *serverOption)

type serverOption struct {
	Authentication
	ack                    AckType
	ackTimeout             time.Duration
	patten                 string
	maxConnectionIdle      time.Duration
	concurrency            int
	readLimit              int64
	readTimeout            time.Duration
	writeTimeout           time.Duration
	activityNotifyInterval time.Duration
	sessionRefreshInterval time.Duration
	maxPendingMessages     int
	messageQueueSize       int
	outboundQueueSize      int
	outboundQueueBytes     int64
	httpReadHeaderTimeout  time.Duration
	httpReadTimeout        time.Duration
	httpWriteTimeout       time.Duration
	httpIdleTimeout        time.Duration
	tlsCertFile            string
	tlsKeyFile             string
	onConnect              func(uid, sessionID string)
	onDisconnect           func(uid, sessionID string)
	onActivity             func(uid, sessionID string)
	onConnection           func(conn *Conn)
}

func WithServerConnectionHook(onConnection func(conn *Conn)) ServerOptions {
	return func(opt *serverOption) {
		opt.onConnection = onConnection
	}
}

func newServerOption(opts ...ServerOptions) *serverOption {
	opt := &serverOption{
		Authentication:         new(authentication),
		maxConnectionIdle:      defaultMaxConnectionIdle,
		patten:                 "/ws",
		ackTimeout:             defaultAckTimeout,
		concurrency:            defaultConcurrency,
		readLimit:              defaultReadLimit,
		readTimeout:            defaultReadTimeout,
		writeTimeout:           defaultWriteTimeout,
		activityNotifyInterval: defaultActivityNotifyInterval,
		sessionRefreshInterval: defaultSessionRefreshInterval,
		maxPendingMessages:     defaultMaxPendingMessages,
		messageQueueSize:       defaultMessageQueueSize,
		outboundQueueSize:      defaultOutboundQueueSize,
		outboundQueueBytes:     defaultOutboundQueueBytes,
		httpReadHeaderTimeout:  defaultHTTPReadHeaderTimeout,
		httpReadTimeout:        defaultHTTPReadTimeout,
		httpWriteTimeout:       defaultHTTPWriteTimeout,
		httpIdleTimeout:        defaultHTTPIdleTimeout,
	}
	for _, o := range opts {
		o(opt)
	}
	return opt
}

func WithServerOutboundQueue(messages int, bytes int64) ServerOptions {
	return func(opt *serverOption) {
		if messages > 0 {
			opt.outboundQueueSize = messages
		}
		if bytes > 0 {
			opt.outboundQueueBytes = bytes
		}
	}
}

func WithServerAuthentication(auth Authentication) ServerOptions {
	return func(opt *serverOption) {
		opt.Authentication = auth
	}
}

func WithServerMaxConnectionIdle(maxConnectionIdle time.Duration) ServerOptions {
	return func(opt *serverOption) {
		if maxConnectionIdle > 0 {
			opt.maxConnectionIdle = maxConnectionIdle
		}
	}
}

func WithServerPatten(patten string) ServerOptions {
	return func(opt *serverOption) {
		if patten != "" {
			opt.patten = patten
		}
	}
}

func WithServerAck(ack AckType) ServerOptions {
	return func(opt *serverOption) {
		opt.ack = ack
	}
}

// WithServerReadLimit sets gorilla's frame read limit.
func WithServerReadLimit(limit int64) ServerOptions {
	return func(opt *serverOption) {
		if limit > 0 {
			opt.readLimit = limit
		}
	}
}

// WithServerReadWriteTimeout sets per-frame read/write deadlines for
// upgraded WebSocket connections.
func WithServerReadWriteTimeout(readTimeout, writeTimeout time.Duration) ServerOptions {
	return func(opt *serverOption) {
		if readTimeout > 0 {
			opt.readTimeout = readTimeout
		}
		if writeTimeout > 0 {
			opt.writeTimeout = writeTimeout
		}
	}
}

// WithServerActivityNotifyInterval throttles the onActivity hook. The hook
// typically performs a Redis round-trip; it is always dispatched
// asynchronously, and this interval bounds how often it fires per connection.
func WithServerActivityNotifyInterval(interval time.Duration) ServerOptions {
	return func(opt *serverOption) {
		if interval > 0 {
			opt.activityNotifyInterval = interval
		}
	}
}

// WithServerHTTPTimeouts sets the underlying net/http server timeouts.
func WithServerHTTPTimeouts(readHeader, read, write, idle time.Duration) ServerOptions {
	return func(opt *serverOption) {
		if readHeader > 0 {
			opt.httpReadHeaderTimeout = readHeader
		}
		if read > 0 {
			opt.httpReadTimeout = read
		}
		if write > 0 {
			opt.httpWriteTimeout = write
		}
		if idle > 0 {
			opt.httpIdleTimeout = idle
		}
	}
}

// WithServerMaxPendingMessages bounds the ACK queue.
func WithServerMaxPendingMessages(n int) ServerOptions {
	return func(opt *serverOption) {
		if n > 0 {
			opt.maxPendingMessages = n
		}
	}
}

// WithServerMessageQueueSize bounds the per-connection business queue.
func WithServerMessageQueueSize(n int) ServerOptions {
	return func(opt *serverOption) {
		if n > 0 {
			opt.messageQueueSize = n
		}
	}
}

// WithServerTLS enables wss: when both files are non-empty the HTTP server
// serves TLS and clients must connect with the wss scheme.
func WithServerTLS(certFile, keyFile string) ServerOptions {
	return func(opt *serverOption) {
		if certFile != "" && keyFile != "" {
			opt.tlsCertFile = certFile
			opt.tlsKeyFile = keyFile
		}
	}
}

// WithServerLifecycle installs online-status hooks. They are called
// outside the connection map lock.
func WithServerLifecycle(onConnect, onDisconnect, onActivity func(uid, sessionID string)) ServerOptions {
	return func(opt *serverOption) {
		opt.onConnect = onConnect
		opt.onDisconnect = onDisconnect
		opt.onActivity = onActivity
	}
}
