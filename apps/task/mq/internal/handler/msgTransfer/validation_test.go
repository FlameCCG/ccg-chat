package msgTransfer

import (
	"testing"

	"easy-chat/ccg-chat/apps/task/mq/mq"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/wuid"
)

func TestValidateChatMessageRejectsForgedConversations(t *testing.T) {
	validSingle := mq.MsgChatTransfer{
		ChatType:       constants.SingleChatType,
		SendId:         "u1",
		RecvId:         "u2",
		ConversationId: wuid.CombineId("u1", "u2"),
	}
	if err := validateChatMessage(&validSingle); err != nil {
		t.Fatalf("valid single chat rejected: %v", err)
	}

	forged := validSingle
	forged.ConversationId = "u9_u8"
	if err := validateChatMessage(&forged); err == nil {
		t.Fatal("forged single conversation accepted")
	}

	group := mq.MsgChatTransfer{
		ChatType:       constants.GroupChatType,
		SendId:         "u1",
		RecvId:         "g1",
		ConversationId: "g1",
	}
	if err := validateChatMessage(&group); err != nil {
		t.Fatalf("valid group chat rejected: %v", err)
	}
	group.RecvId = "g2"
	if err := validateChatMessage(&group); err == nil {
		t.Fatal("group recvId/conversationId mismatch accepted")
	}
}

func TestValidateMarkReadMessageOwnership(t *testing.T) {
	single := mq.MsgMarkRead{
		ChatType:       constants.SingleChatType,
		SendId:         "u1",
		RecvId:         "u2",
		ConversationId: wuid.CombineId("u1", "u2"),
		MsgIds:         []string{"m1"},
	}
	if err := validateMarkReadMessage(&single); err != nil {
		t.Fatalf("valid single markRead rejected: %v", err)
	}
	single.ConversationId = "u3_u4"
	if err := validateMarkReadMessage(&single); err == nil {
		t.Fatal("cross-conversation msgIds accepted")
	}

	group := mq.MsgMarkRead{
		ChatType:       constants.GroupChatType,
		SendId:         "u1",
		RecvId:         "g1",
		ConversationId: "g1",
		MsgIds:         []string{"m1", "m2"},
	}
	if err := validateMarkReadMessage(&group); err != nil {
		t.Fatalf("valid group markRead rejected: %v", err)
	}
	group.ConversationId = "g2"
	if err := validateMarkReadMessage(&group); err == nil {
		t.Fatal("group conversation mismatch accepted")
	}
}

func TestValidateRejectsEmptyIdentifiers(t *testing.T) {
	if err := validateChatMessage(&mq.MsgChatTransfer{ChatType: constants.GroupChatType}); err == nil {
		t.Fatal("empty chat message accepted")
	}
	if err := validateMarkReadMessage(&mq.MsgMarkRead{ChatType: constants.SingleChatType}); err == nil {
		t.Fatal("empty markRead message accepted")
	}
}
