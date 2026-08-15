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

type testAuth struct{}

func (a *testAuth) Auth(w http.ResponseWriter, r *http.Request) bool {
	return true
}

func (a *testAuth) UserId(r *http.Request) string {
	return r.Header.Get("x-user-id")
}

func TestServerConnLifecycleAndConcurrency(t *testing.T) {
	srv := NewServer("127.0.0.1:0",
		WithServerAuthentication(&testAuth{}),
		WithServerAck(OnlyAck),
	)

	// Create test HTTP server
	httpSrv := httptest.NewServer(http.HandlerFunc(srv.ServerWs))
	defer httpSrv.Close()

	wsURL := "ws" + strings.TrimPrefix(httpSrv.URL, "http")

	header := http.Header{}
	header.Set("x-user-id", "user_1")

	// Connect client
	dialer := websocket.Dialer{}
	conn, _, err := dialer.Dial(wsURL, header)
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer conn.Close()

	time.Sleep(50 * time.Millisecond)

	// Verify server connection lookup
	c := srv.GetConn("user_1")
	if c == nil {
		t.Fatalf("expected server to have conn for user_1")
	}

	conns := srv.GetConns("user_1", "user_offline")
	if len(conns) != 1 {
		t.Fatalf("expected GetConns to ignore offline users, got %d conns", len(conns))
	}

	// Concurrent writes should not panic
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_ = srv.SendByUserId(&Message{
				FrameType: FrameData,
				Id:        "msg_concurrent",
				Method:    "test",
			}, "user_1")
		}(i)
	}
	wg.Wait()

	// Clean close
	srv.Close(c)
	if srv.GetConn("user_1") != nil {
		t.Fatalf("user_1 conn should be removed after Close")
	}
}
