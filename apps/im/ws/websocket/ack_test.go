package websocket

import (
	"errors"
	"testing"
)

func newQueueConn(maxPending, queueSize int) *Conn {
	if maxPending <= 0 {
		maxPending = 2
	}
	if queueSize <= 0 {
		queueSize = 2
	}
	return &Conn{
		done:               make(chan struct{}),
		maxPendingMessages: maxPending,
		readMessage:        make([]*Message, 0, maxPending),
		readMessageSeq:     make(map[string]*ackState, maxPending),
		messageChan:        make(chan *Message, queueSize),
		ackNotify:          make(chan struct{}, 1),
	}
}

func TestAppendMsgMqValidatesFrameTypeAndID(t *testing.T) {
	conn := newQueueConn(2, 2)

	if err := conn.appendMsgMq(&Message{FrameType: FrameData}); !errors.Is(err, ErrEmptyMessageId) {
		t.Fatalf("empty id error = %v, want ErrEmptyMessageId", err)
	}
	if err := conn.appendMsgMq(&Message{FrameType: FrameNoAck, Id: "m1"}); !errors.Is(err, ErrInvalidFrameForAck) {
		t.Fatalf("noack frame error = %v, want ErrInvalidFrameForAck", err)
	}
	if err := conn.appendMsgMq(&Message{FrameType: FrameAck, Id: "ghost", AckSeq: 1}); !errors.Is(err, ErrAckUnknownMessage) {
		t.Fatalf("unknown ack error = %v, want ErrAckUnknownMessage", err)
	}

	if err := conn.appendMsgMq(&Message{FrameType: FrameData, Id: "m1"}); err != nil {
		t.Fatalf("append data: %v", err)
	}
	if err := conn.appendMsgMq(&Message{FrameType: FrameData, Id: "m1", AckSeq: 99}); !errors.Is(err, ErrDuplicateMessageId) {
		t.Fatalf("duplicate data error = %v, want ErrDuplicateMessageId", err)
	}
	// A duplicate Data frame with a higher AckSeq must NOT advance ACK state.
	if got := conn.readMessageSeq["m1"].clientAckSeq; got != 0 {
		t.Fatalf("duplicate Data advanced ack state to %d", got)
	}

	if err := conn.appendMsgMq(&Message{FrameType: FrameAck, Id: "m1", AckSeq: 7}); err != nil {
		t.Fatalf("append ack: %v", err)
	}
	if got := conn.readMessageSeq["m1"].clientAckSeq; got != 7 {
		t.Fatalf("ack seq = %d, want 7", got)
	}
	// Older/lower ACK must not regress state.
	if err := conn.appendMsgMq(&Message{FrameType: FrameAck, Id: "m1", AckSeq: 5}); err != nil {
		t.Fatalf("append lower ack: %v", err)
	}
	if got := conn.readMessageSeq["m1"].clientAckSeq; got != 7 {
		t.Fatalf("lower ack regressed state to %d", got)
	}
}

func TestAppendMsgMqQueueIsBounded(t *testing.T) {
	conn := newQueueConn(1, 1)
	if err := conn.appendMsgMq(&Message{FrameType: FrameData, Id: "m1"}); err != nil {
		t.Fatal(err)
	}
	if err := conn.appendMsgMq(&Message{FrameType: FrameData, Id: "m2"}); !errors.Is(err, ErrAckQueueFull) {
		t.Fatalf("overflow error = %v, want ErrAckQueueFull", err)
	}
}

func TestEnqueueMessageIsBoundedAndCloseAware(t *testing.T) {
	conn := newQueueConn(1, 1)
	if err := conn.enqueueMessage(&Message{FrameType: FrameNoAck, Id: "m1"}); err != nil {
		t.Fatal(err)
	}
	if err := conn.enqueueMessage(&Message{FrameType: FrameNoAck, Id: "m2"}); !errors.Is(err, ErrMessageQueueFull) {
		t.Fatalf("overflow error = %v, want ErrMessageQueueFull", err)
	}
	_ = conn.Close()
	if err := conn.enqueueMessage(&Message{FrameType: FrameNoAck, Id: "m3"}); !errors.Is(err, ErrConnClosed) {
		t.Fatalf("closed error = %v, want ErrConnClosed", err)
	}
}

func TestIsAckOnlyDataFrames(t *testing.T) {
	s := &Server{opt: &serverOption{ack: OnlyAck}}

	tests := []struct {
		name string
		msg  *Message
		want bool
	}{
		{"nil means ack mode enabled", nil, true},
		{"data waits for ack", &Message{FrameType: FrameData}, true},
		{"noack bypasses ack", &Message{FrameType: FrameNoAck}, false},
		{"ack updates state only", &Message{FrameType: FrameAck}, false},
		{"ping bypasses ack", &Message{FrameType: FramePing}, false},
		{"err bypasses ack", &Message{FrameType: FrameErr}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := s.isAck(tt.msg); got != tt.want {
				t.Fatalf("isAck(%v) = %v, want %v", tt.msg, got, tt.want)
			}
		})
	}

	s.opt.ack = NoAck
	if s.isAck(&Message{FrameType: FrameData}) {
		t.Fatal("NoAck mode must not queue any frame")
	}
}

func BenchmarkAppendMsgMq(b *testing.B) {
	conn := newQueueConn(b.N+1, b.N+1)
	msg := &Message{FrameType: FrameData, Id: "m1"}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg.Id = "m"
		_ = conn.appendMsgMq(msg)
	}
}
