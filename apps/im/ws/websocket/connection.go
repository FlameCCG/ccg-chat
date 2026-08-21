package websocket

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

var (
	ErrConnClosed         = errors.New("websocket connection closed")
	ErrMessageQueueFull   = errors.New("websocket message queue full")
	ErrEmptyMessageId     = errors.New("empty message id")
	ErrDuplicateMessageId = errors.New("duplicate message id")
	ErrAckQueueFull       = errors.New("ack queue full")
	ErrAckUnknownMessage  = errors.New("ack for unknown message")
	ErrInvalidFrameForAck = errors.New("only data frames can enter ack queue")
	ErrOutboundQueueFull  = errors.New("websocket outbound queue full")
	ErrOutboundBytesFull  = errors.New("websocket outbound byte limit exceeded")
)

// ackState is the per-message ACK state kept while a connection runs in ACK mode.
// The original Data frame is stored separately in readMessage to preserve order.
type ackState struct {
	msg          *Message
	clientAckSeq int
	serverAckSeq int
	ackTime      time.Time
	errCount     int
}

// Conn wraps a WebSocket connection with idle detection, an ACK state
// machine and bounded in-memory queues.
type Conn struct {
	*websocket.Conn

	Uid       string
	SessionID string
	s         *Server

	writeMu   sync.Mutex
	closeOnce sync.Once
	done      chan struct{}
	ctx       context.Context
	cancel    context.CancelFunc

	// lastActive is an atomic nanosecond timestamp updated on every
	// successful read or write. keepAlive uses it instead of the old
	// zero-value time.Time sentinel, which was reversed.
	lastActive atomic.Int64

	// lastNotify throttles onActivity dispatches (online-status refresh).
	lastNotify        atomic.Int64
	lastWriteDeadline atomic.Int64

	maxConnectionIdle  time.Duration
	maxPendingMessages int

	messageMu        sync.Mutex
	readMessage      []*Message
	readMessageSeq   map[string]*ackState
	messageChan      chan *Message
	ackNotify        chan struct{}
	outbound         chan []byte
	outboundBytes    atomic.Int64
	maxOutboundBytes int64

	disconnectOnce sync.Once
}

// NewConn upgrades an HTTP request and starts the idle watchdog.
func NewConn(s *Server, w http.ResponseWriter, r *http.Request) *Conn {
	c, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		s.Errorf("upgrade err: %v", err)
		return nil
	}
	connCtx, cancel := context.WithCancel(context.Background())
	conn := &Conn{
		Conn:               c,
		s:                  s,
		maxConnectionIdle:  s.opt.maxConnectionIdle,
		maxPendingMessages: s.opt.maxPendingMessages,
		done:               make(chan struct{}),
		ctx:                connCtx,
		cancel:             cancel,
		readMessage:        make([]*Message, 0, 2),
		readMessageSeq:     make(map[string]*ackState, 2),
		messageChan:        make(chan *Message, s.opt.messageQueueSize),
		ackNotify:          make(chan struct{}, 1),
		outbound:           make(chan []byte, s.opt.outboundQueueSize),
		maxOutboundBytes:   s.opt.outboundQueueBytes,
	}
	now := time.Now().UnixNano()
	conn.lastActive.Store(now)
	conn.lastNotify.Store(now)
	conn.lastWriteDeadline.Store(now)

	c.SetPingHandler(func(appData string) error {
		if s.opt.readTimeout > 0 {
			_ = c.SetReadDeadline(time.Now().Add(s.opt.readTimeout))
		}
		conn.touch()
		return c.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(s.opt.writeTimeout))
	})
	c.SetPongHandler(func(appData string) error {
		if s.opt.readTimeout > 0 {
			_ = c.SetReadDeadline(time.Now().Add(s.opt.readTimeout))
		}
		conn.touch()
		return nil
	})
	conn.SetReadLimit(s.opt.readLimit)
	return conn
}

func (c *Conn) Start() {
	if c == nil {
		return
	}
	go c.keepAlive()
}

func (c *Conn) Context() context.Context {
	if c.ctx == nil {
		return context.Background()
	}
	return c.ctx
}

func (c *Conn) enqueueOutbound(data []byte) error {
	if c.Closed() {
		return ErrConnClosed
	}
	size := int64(len(data))
	if size > c.maxOutboundBytes {
		return ErrOutboundBytesFull
	}
	if c.outboundBytes.Add(size) > c.maxOutboundBytes {
		c.outboundBytes.Add(-size)
		return ErrOutboundBytesFull
	}
	select {
	case c.outbound <- data:
		return nil
	case <-c.done:
		c.outboundBytes.Add(-size)
		return ErrConnClosed
	default:
		c.outboundBytes.Add(-size)
		return ErrOutboundQueueFull
	}
}

// touch updates the last-activity timestamp and notifies the server's
// activity hook at most once per notify interval, in a fresh goroutine.
// It is called while the write lock is held, so the Redis round-trip behind
// onActivity must never run synchronously here: a slow Redis would block
// every writer (push/ACK/error frames) on this connection.
func (c *Conn) touch() {
	now := time.Now().UnixNano()
	c.lastActive.Store(now)
	if c.s == nil || c.s.opt.onActivity == nil || c.Uid == "" {
		return
	}
	if last := c.lastNotify.Load(); now-last < int64(c.s.opt.activityNotifyInterval) {
		return
	}
	// CAS keeps exactly one notifier per interval even under concurrency.
	if !c.lastNotify.CompareAndSwap(c.lastNotify.Load(), now) {
		return
	}
	uid, sessionID := c.Uid, c.SessionID
	go c.s.opt.onActivity(uid, sessionID)
}

// Closed reports whether the connection has been closed or the server has
// asked this connection to stop.
func (c *Conn) Closed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

func (c *Conn) signalAck() {
	select {
	case c.ackNotify <- struct{}{}:
	default:
	}
}

// appendMsgMq handles a frame read from the client while the server is in
// ACK mode. Only FrameData may create pending state; only FrameAck may
// advance an existing pending state. The queue and map are bounded and
// every Data frame must carry a non-empty, connection-unique ID.
func (c *Conn) appendMsgMq(msg *Message) error {
	c.messageMu.Lock()
	defer c.messageMu.Unlock()

	switch msg.FrameType {
	case FrameAck:
		if msg.Id == "" {
			return ErrEmptyMessageId
		}
		state, ok := c.readMessageSeq[msg.Id]
		if !ok {
			return ErrAckUnknownMessage
		}
		if msg.AckSeq > state.clientAckSeq {
			state.clientAckSeq = msg.AckSeq
			c.signalAck()
		}
		return nil

	case FrameData:
		if msg.Id == "" {
			return ErrEmptyMessageId
		}
		if _, exists := c.readMessageSeq[msg.Id]; exists {
			return ErrDuplicateMessageId
		}
		if len(c.readMessage) >= c.maxPendingMessages {
			return ErrAckQueueFull
		}
		c.readMessage = append(c.readMessage, msg)
		c.readMessageSeq[msg.Id] = &ackState{msg: msg}
		c.signalAck()
		return nil

	default:
		return ErrInvalidFrameForAck
	}
}

// enqueueMessage delivers a non-ACK frame (or a frame already released by
// the ACK state machine) to the per-connection serial worker. It never
// blocks forever and never grows without bound.
func (c *Conn) enqueueMessage(msg *Message) error {
	select {
	case <-c.done:
		return ErrConnClosed
	default:
	}
	select {
	case c.messageChan <- msg:
		return nil
	case <-c.done:
		return ErrConnClosed
	default:
		return ErrMessageQueueFull
	}
}

// waitAckEvent blocks until an ACK-related event arrives or the connection
// closes. All ACK modes use this channel instead of time.After polling.
func (c *Conn) waitAckEvent() bool {
	select {
	case <-c.done:
		return false
	case <-c.ackNotify:
		return true
	}
}

// waitAckEventOrTimer is event-driven timeout waiting without busy polling.
func (c *Conn) waitAckEventOrTimer(d time.Duration) bool {
	if d <= 0 {
		return c.waitAckEvent()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-c.done:
		return false
	case <-c.ackNotify:
		return true
	case <-timer.C:
		return true
	}
}

// ReadMessage reads a message and updates the last-activity timestamp.
func (c *Conn) ReadMessage() (msgType int, p []byte, err error) {
	msgType, p, err = c.Conn.ReadMessage()
	if err == nil {
		c.touch()
	}
	return
}

// Close closes the connection and signals every goroutine parked on done.
func (c *Conn) Close() error {
	var err error
	c.closeOnce.Do(func() {
		close(c.done)
		if c.cancel != nil {
			c.cancel()
		}
		if c.Conn != nil {
			err = c.Conn.Close()
		}
		for {
			select {
			case data := <-c.outbound:
				c.outboundBytes.Add(-int64(len(data)))
			default:
				return
			}
		}
	})
	return err
}

// WriteMessage serializes writes and updates the last-activity timestamp
// only after a successful write.
func (c *Conn) WriteMessage(msgType int, data []byte) error {
	return c.writeFrame(msgType, data)
}

func (c *Conn) writeFrame(msgType int, data []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if c.s != nil && c.s.opt.writeTimeout > 0 {
		now := time.Now().UnixNano()
		if now-c.lastWriteDeadline.Load() > int64(time.Second) {
			_ = c.Conn.SetWriteDeadline(time.Now().Add(c.s.opt.writeTimeout))
			c.lastWriteDeadline.Store(now)
		}
	}
	if err := c.Conn.WriteMessage(msgType, data); err != nil {
		return err
	}
	c.touch()
	return nil
}

// keepAlive closes connections that have been idle for too long. It always
// has a valid lastActive value and never treats an empty timestamp as
// "just read", so silent connections are actually recycled.
func (c *Conn) keepAlive() {
	var idleTimer *time.Timer
	var idle <-chan time.Time
	if c.maxConnectionIdle > 0 {
		idleTimer = time.NewTimer(c.maxConnectionIdle)
		idle = idleTimer.C
		defer idleTimer.Stop()
	}
	refreshTimer := time.NewTimer(sessionRefreshDelay(c.s.opt.sessionRefreshInterval, c.SessionID))
	defer refreshTimer.Stop()
	for {
		select {
		case <-idle:
			idleFor := time.Since(time.Unix(0, c.lastActive.Load()))
			if idleFor >= c.maxConnectionIdle {
				c.s.Close(c)
				return
			}
			idleTimer.Reset(c.maxConnectionIdle - idleFor)
		case <-refreshTimer.C:
			if c.s.opt.onActivity != nil && c.Uid != "" {
				go c.s.opt.onActivity(c.Uid, c.SessionID)
			}
			refreshTimer.Reset(sessionRefreshDelay(c.s.opt.sessionRefreshInterval, c.SessionID))
		case <-c.done:
			return
		}
	}
}

func sessionRefreshDelay(base time.Duration, sessionID string) time.Duration {
	if base <= 0 {
		base = defaultSessionRefreshInterval
	}
	var seed int64
	for index := 0; index < len(sessionID); index++ {
		seed = seed*33 + int64(sessionID[index])
	}
	jitterRange := base / 10
	if jitterRange <= 0 {
		return base
	}
	return base - jitterRange + time.Duration(seed%int64(2*jitterRange))
}
