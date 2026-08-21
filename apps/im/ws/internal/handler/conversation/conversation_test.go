package conversation

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"ccg-chat/apps/im/ws/internal/svc"
	"ccg-chat/apps/im/ws/websocket"
	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/imcontract"
	"ccg-chat/pkg/wuid"

	gorillaws "github.com/gorilla/websocket"
	"github.com/segmentio/kafka-go"
)

// fakeChatPusher 替身 Kafka 推送端：只记录被推送的消息，不发网络请求。
type fakeChatPusher struct {
	mu   sync.Mutex
	msgs []*imcontract.ChatCommand
}

func (f *fakeChatPusher) PublishJSON(_ context.Context, _ string, value any, _ ...kafka.Header) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	msg, ok := value.(imcontract.ChatCommand)
	if !ok {
		return errors.New("unexpected message type")
	}
	f.msgs = append(f.msgs, &msg)
	return nil
}

func (f *fakeChatPusher) pushed() []*imcontract.ChatCommand {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*imcontract.ChatCommand(nil), f.msgs...)
}

type uidAuth struct{}

func (a *uidAuth) Auth(w http.ResponseWriter, r *http.Request) bool { return true }
func (a *uidAuth) UserId(r *http.Request) string                    { return r.Header.Get("x-user-id") }

// TestChatSingleChatEndToEnd 覆盖单聊消息在网关内的完整流转：
// 握手鉴权 -> 路由分发 -> 发送者校验 -> Kafka 推送 -> accepted 回执。
func TestChatSingleChatEndToEnd(t *testing.T) {
	pusher := &fakeChatPusher{}
	svcCtx := &svc.ServiceContext{ChatProducer: pusher}

	srv := websocket.NewServer("127.0.0.1:0",
		websocket.WithServerAuthentication(&uidAuth{}),
		websocket.WithServerAck(websocket.NoAck),
		websocket.WithServerReadWriteTimeout(5*time.Second, 5*time.Second),
	)
	srv.AddRoute([]websocket.Route{
		{Method: "conversation.chat", Handler: Chat(svcCtx)},
	})

	httpSrv := httptest.NewServer(http.HandlerFunc(srv.ServerWs))
	defer httpSrv.Close()

	wsURL := "ws" + strings.TrimPrefix(httpSrv.URL, "http")
	header := http.Header{}
	header.Set("x-user-id", "u1")

	conn, _, err := gorillaws.DefaultDialer.Dial(wsURL, header)
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))

	frame := map[string]interface{}{
		"frameType": int(websocket.FrameData),
		"id":        "f1",
		"method":    "conversation.chat",
		"data": map[string]interface{}{
			"recvId":      "u2",
			"chatType":    int(constants.SingleChatType),
			"clientMsgId": "cm1",
			"msg": map[string]interface{}{
				"mType":   1,
				"content": "hello",
			},
		},
	}
	if err := conn.WriteJSON(frame); err != nil {
		t.Fatalf("failed to write frame: %v", err)
	}

	var receipt websocket.Message
	if err := conn.ReadJSON(&receipt); err != nil {
		t.Fatalf("failed to read receipt: %v", err)
	}
	if receipt.Method != "conversation.accepted" {
		t.Fatalf("receipt method = %q, want conversation.accepted", receipt.Method)
	}
	raw, err := json.Marshal(receipt.Data)
	if err != nil {
		t.Fatalf("failed to marshal receipt data: %v", err)
	}
	var chatReceipt struct {
		ClientMsgId    string `json:"clientMsgId"`
		ConversationId string `json:"conversationId"`
		Status         string `json:"status"`
	}
	if err := json.Unmarshal(raw, &chatReceipt); err != nil {
		t.Fatalf("failed to unmarshal receipt data: %v", err)
	}
	wantConv := wuid.CombineId("u1", "u2")
	if chatReceipt.ClientMsgId != "cm1" || chatReceipt.ConversationId != wantConv || chatReceipt.Status != "accepted" {
		t.Fatalf("unexpected receipt: %+v", chatReceipt)
	}

	msgs := pusher.pushed()
	if len(msgs) != 1 {
		t.Fatalf("pushed %d messages, want 1", len(msgs))
	}
	got := msgs[0]
	if got.SendID != "u1" || got.RecvID != "u2" || got.ClientMsgID != "cm1" ||
		got.ConversationID != wantConv || got.Content != "hello" {
		t.Fatalf("unexpected pushed message: %+v", got)
	}
}

// TestChatRequiresClientMsgId 校验幂等投递所必需的客户端消息 ID 缺失时，
// 网关回错误帧而不是静默推送。
func TestChatRequiresClientMsgId(t *testing.T) {
	pusher := &fakeChatPusher{}
	svcCtx := &svc.ServiceContext{ChatProducer: pusher}

	srv := websocket.NewServer("127.0.0.1:0",
		websocket.WithServerAuthentication(&uidAuth{}),
		websocket.WithServerAck(websocket.NoAck),
		websocket.WithServerReadWriteTimeout(5*time.Second, 5*time.Second),
	)
	srv.AddRoute([]websocket.Route{
		{Method: "conversation.chat", Handler: Chat(svcCtx)},
	})

	httpSrv := httptest.NewServer(http.HandlerFunc(srv.ServerWs))
	defer httpSrv.Close()

	wsURL := "ws" + strings.TrimPrefix(httpSrv.URL, "http")
	header := http.Header{}
	header.Set("x-user-id", "u1")

	conn, _, err := gorillaws.DefaultDialer.Dial(wsURL, header)
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))

	frame := map[string]interface{}{
		"frameType": int(websocket.FrameData),
		"method":    "conversation.chat",
		"data": map[string]interface{}{
			"recvId":   "u2",
			"chatType": int(constants.SingleChatType),
			"msg": map[string]interface{}{
				"mType":   1,
				"content": "hello",
			},
		},
	}
	if err := conn.WriteJSON(frame); err != nil {
		t.Fatalf("failed to write frame: %v", err)
	}

	var resp websocket.Message
	if err := conn.ReadJSON(&resp); err != nil {
		t.Fatalf("failed to read response: %v", err)
	}
	if resp.FrameType != websocket.FrameErr {
		t.Fatalf("frameType = %d, want %d (FrameErr)", resp.FrameType, websocket.FrameErr)
	}
	if n := len(pusher.pushed()); n != 0 {
		t.Fatalf("pushed %d messages, want 0", n)
	}
}
