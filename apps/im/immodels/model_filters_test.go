package immodels

import (
	"testing"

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


