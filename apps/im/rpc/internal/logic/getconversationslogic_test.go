package logic

import (
	"math"
	"testing"

	"easy-chat/ccg-chat/apps/im/immodels"
	"easy-chat/ccg-chat/pkg/constants"
)

func TestClampInt32(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value int64
		want  int32
	}{
		{name: "within range", value: 42, want: 42},
		{name: "upper bound", value: math.MaxInt32 + 1, want: math.MaxInt32},
		{name: "lower bound", value: math.MinInt32 - 1, want: math.MinInt32},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := clampInt32(tt.value); got != tt.want {
				t.Fatalf("clampInt32(%d) = %d, want %d", tt.value, got, tt.want)
			}
		})
	}
}

func TestUserConversationToRPC(t *testing.T) {
	t.Parallel()

	row := &immodels.UserConversation{
		UserId:         "u1",
		ConversationId: "c1",
		ChatType:       constants.GroupChatType,
		IsShow:         true,
		Total:          8,
		Seq:            13,
		Msg: &immodels.ChatLog{
			ConversationId: "c1",
			SendId:         "u2",
			RecvId:         "g1",
			MsgType:        constants.TextMType,
			ChatType:       constants.GroupChatType,
			MsgContent:     "hello",
			SendTime:       100,
			ReadUsers:      []string{"u1"},
		},
	}

	got := userConversationToRPC(row)
	if got.ConversationId != "c1" || got.ChatType != int32(constants.GroupChatType) {
		t.Fatalf("unexpected identity: %#v", got)
	}
	if !got.IsShow || got.Total != 8 || got.Seq != 13 {
		t.Fatalf("unexpected user state: %#v", got)
	}
	if got.Msg == nil || got.Msg.MsgContent != "hello" || got.Msg.SendTime != 100 {
		t.Fatalf("unexpected latest message: %#v", got.Msg)
	}
}
