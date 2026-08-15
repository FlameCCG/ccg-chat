package websocket

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type hardeningAuth struct{}

func (*hardeningAuth) Auth(http.ResponseWriter, *http.Request) bool { return true }
func (*hardeningAuth) UserId(r *http.Request) string                { return r.Header.Get("x-user-id") }

func dialTestServer(t *testing.T, srv *Server, uid string) *websocket.Conn {
	t.Helper()
	httpSrv := httptest.NewServer(http.HandlerFunc(srv.ServerWs))
	t.Cleanup(httpSrv.Close)
	wsURL := "ws" + strings.TrimPrefix(httpSrv.URL, "http")
	header := http.Header{}
	header.Set("x-user-id", uid)
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, header)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestFrameNoAckRunsBusinessMethod(t *testing.T) {
	got := make(chan string, 1)
	srv := NewServer("127.0.0.1:0",
		WithServerAuthentication(&hardeningAuth{}),
		WithServerAck(OnlyAck),
	)
	srv.AddRoute([]Route{{Method: "noack.echo", Handler: func(s *Server, c *Conn, m *Message) {
		got <- m.Id
	}}})

	conn := dialTestServer(t, srv, "u1")
	if err := conn.WriteJSON(&Message{FrameType: FrameNoAck, Id: "n1", Method: "noack.echo"}); err != nil {
		t.Fatal(err)
	}
	select {
	case id := <-got:
		if id != "n1" {
			t.Fatalf("got id %q, want n1", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("FrameNoAck was silently dropped")
	}
}

func TestHandlerWritePreservesMessageOrder(t *testing.T) {
	var (
		mu    sync.Mutex
		order []string
	)
	srv := NewServer("127.0.0.1:0", WithServerAuthentication(&hardeningAuth{}))
	srv.AddRoute([]Route{{Method: "ordered", Handler: func(s *Server, c *Conn, m *Message) {
		time.Sleep(2 * time.Millisecond)
		mu.Lock()
		order = append(order, m.Id)
		mu.Unlock()
	}}})

	conn := dialTestServer(t, srv, "u1")
	const n = 20
	for i := 0; i < n; i++ {
		if err := conn.WriteJSON(&Message{FrameType: FrameData, Id: string(rune('a' + i)), Method: "ordered"}); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		mu.Lock()
		done := len(order) == n
		mu.Unlock()
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only handled %d/%d messages", len(order), n)
		}
		time.Sleep(10 * time.Millisecond)
	}
	for i := 0; i < n; i++ {
		want := string(rune('a' + i))
		if order[i] != want {
			t.Fatalf("order[%d] = %q, want %q; full order %v", i, order[i], want, order)
		}
	}
}

func TestReadLimitRejectsOversizedFrames(t *testing.T) {
	srv := NewServer("127.0.0.1:0",
		WithServerAuthentication(&hardeningAuth{}),
		WithServerReadLimit(16),
	)
	conn := dialTestServer(t, srv, "u1")
	// Server closes the connection when the frame exceeds 16 bytes.
	_ = conn.WriteMessage(websocket.TextMessage, []byte(strings.Repeat("x", 128)))
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err := conn.ReadMessage()
	if err == nil {
		t.Fatal("expected oversized frame to be rejected")
	}
}

func TestIdleConnectionIsRecycled(t *testing.T) {
	srv := NewServer("127.0.0.1:0",
		WithServerAuthentication(&hardeningAuth{}),
		WithServerMaxConnectionIdle(150*time.Millisecond),
	)
	conn := dialTestServer(t, srv, "u1")
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := conn.ReadMessage(); err == nil {
		t.Fatal("expected idle connection to be closed by keepAlive")
	}
	if got := srv.GetConn("u1"); got != nil {
		t.Fatal("idle conn was not removed from server maps")
	}
}
