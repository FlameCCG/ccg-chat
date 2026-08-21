package websocket

import (
	"errors"
	"testing"
)

func TestOutboundQueueBoundsMessagesAndBytes(t *testing.T) {
	t.Parallel()

	connection := &Conn{done: make(chan struct{}), outbound: make(chan []byte, 1), maxOutboundBytes: 4}
	if err := connection.enqueueOutbound([]byte("1234")); err != nil {
		t.Fatalf("first enqueue error = %v", err)
	}
	if err := connection.enqueueOutbound([]byte("1")); !errors.Is(err, ErrOutboundBytesFull) {
		t.Fatalf("byte overflow error = %v", err)
	}
	queued := <-connection.outbound
	connection.outboundBytes.Add(-int64(len(queued)))
	wsOutboundQueued.Dec()
	wsOutboundBytes.Sub(float64(len(queued)))
	if err := connection.enqueueOutbound([]byte("1")); err != nil {
		t.Fatalf("second enqueue error = %v", err)
	}
	if err := connection.enqueueOutbound([]byte("1")); !errors.Is(err, ErrOutboundQueueFull) {
		t.Fatalf("message overflow error = %v", err)
	}
	_ = connection.Close()
}

func TestServerMaintainsLocalGroupSubscriptions(t *testing.T) {
	t.Parallel()

	server := NewServer("127.0.0.1:0")
	first := &Conn{Uid: "u1", done: make(chan struct{})}
	second := &Conn{Uid: "u2", done: make(chan struct{})}
	server.userToConn[first.Uid] = first
	server.userToConn[second.Uid] = second
	server.SubscribeGroups(first, "g1")
	server.SubscribeGroups(second, "g1")
	if got := len(server.GroupConns("g1")); got != 2 {
		t.Fatalf("group connections = %d, want 2", got)
	}
	server.UnsubscribeGroup(first, "g1")
	if got := len(server.GroupConns("g1")); got != 1 {
		t.Fatalf("group connections after unsubscribe = %d, want 1", got)
	}
	server.SetGroupSnapshot("g1", []string{"u1"}, 7)
	connections := server.GroupConns("g1")
	if len(connections) != 1 || connections[0] != first || server.GroupVersion("g1") != 7 {
		t.Fatalf("unexpected snapshot connections=%#v version=%d", connections, server.GroupVersion("g1"))
	}
}
