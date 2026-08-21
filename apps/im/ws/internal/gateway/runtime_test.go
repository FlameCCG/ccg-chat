package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"ccg-chat/apps/im/ws/internal/svc"
	wsserver "ccg-chat/apps/im/ws/websocket"
	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/imcontract"
	"ccg-chat/pkg/kafkax"
	gorillaws "github.com/gorilla/websocket"
)

type testAuth struct{}

func (testAuth) Auth(http.ResponseWriter, *http.Request) bool { return true }
func (testAuth) UserId(request *http.Request) string          { return request.Header.Get("x-user-id") }

func TestHandleDeliveryRoutesPersistedAndSinglePush(t *testing.T) {
	server := wsserver.NewServer("127.0.0.1:0", wsserver.WithServerAuthentication(testAuth{}))
	httpServer := httptest.NewServer(http.HandlerFunc(server.ServerWs))
	defer httpServer.Close()

	sender := dialUser(t, httpServer.URL, "u1")
	defer sender.Close()
	receiver := dialUser(t, httpServer.URL, "u2")
	defer receiver.Close()
	runtime := &Runtime{svcCtx: &svc.ServiceContext{}, server: server, deduper: newEventDeduper(100, time.Minute)}
	event := imcontract.DeliveryEvent{
		EventID: "event-1", MessageID: "message-1", ConversationID: "u1_u2",
		Sequence: 7, ChatType: constants.SingleChatType, SendID: "u1", RecvID: "u2",
		ClientMsgID: "client-1", MessageType: constants.TextMType, Content: "hello", SendTime: time.Now().UnixNano(),
	}
	value, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.handleDelivery(context.Background(), kafkax.Record{Key: []byte("u1_u2"), Value: value}); err != nil {
		t.Fatalf("handleDelivery() error = %v", err)
	}

	assertMethod(t, sender, "conversation.persisted")
	assertMethod(t, receiver, "push")
}

func dialUser(t *testing.T, serverURL, userID string) *gorillaws.Conn {
	t.Helper()
	header := http.Header{"x-user-id": []string{userID}}
	connection, _, err := gorillaws.DefaultDialer.Dial("ws"+strings.TrimPrefix(serverURL, "http"), header)
	if err != nil {
		t.Fatal(err)
	}
	return connection
}

func assertMethod(t *testing.T, connection *gorillaws.Conn, method string) {
	t.Helper()
	if err := connection.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var message wsserver.Message
	if err := connection.ReadJSON(&message); err != nil {
		t.Fatal(err)
	}
	if message.Method != method {
		t.Fatalf("method = %q, want %q", message.Method, method)
	}
}
