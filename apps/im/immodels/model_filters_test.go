package immodels

import (
	"testing"

	"easy-chat/ccg-chat/pkg/constants"
	"go.mongodb.org/mongo-driver/bson"
)

func TestIdempotentChatLogFilterUsesSenderAndClientMsgID(t *testing.T) {
	filter := idempotentChatLogFilter("u1", "cm1")
	if filter["sendId"] != "u1" || filter["clientMsgId"] != "cm1" {
		t.Fatalf("unexpected filter: %#v", filter)
	}
	if len(filter) != 2 {
		t.Fatalf("filter should not contain extra identity fields: %#v", filter)
	}
}

func TestLatestMessageFilterNeverRollsBackNewerMessage(t *testing.T) {
	filter := latestMessageFilter("c1", 100)
	or, ok := filter["$or"].([]bson.M)
	if !ok || len(or) != 2 {
		t.Fatalf("unexpected $or filter: %#v", filter)
	}
	if or[1]["msg.sendTime"] == nil {
		t.Fatalf("missing sendTime guard: %#v", filter)
	}
	guard, ok := or[1]["msg.sendTime"].(bson.M)
	if !ok || guard["$lte"] != int64(100) {
		t.Fatalf("sendTime guard must require <= 100: %#v", filter)
	}
}

func TestChatLogCompatReadRecordsPrefersReadUsersForGroups(t *testing.T) {
	log := &ChatLog{
		ChatType:    constants.GroupChatType,
		ReadRecords: []byte("stale"),
		ReadUsers:   []string{"u1", "u2"},
	}
	got := string(log.CompatReadRecords())
	if got != `["u1","u2"]` {
		t.Fatalf("CompatReadRecords() = %q", got)
	}

	single := &ChatLog{ChatType: constants.SingleChatType, ReadRecords: []byte{1}}
	if string(single.CompatReadRecords()) != string([]byte{1}) {
		t.Fatalf("single chat compat records changed: %q", single.CompatReadRecords())
	}
}
