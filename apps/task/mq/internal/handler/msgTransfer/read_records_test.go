package msgTransfer

import (
	"encoding/base64"
	"encoding/json"
	"reflect"
	"testing"

	"easy-chat/ccg-chat/apps/im/immodels"
	"easy-chat/ccg-chat/pkg/constants"
)

func TestEncodeReadRecords(t *testing.T) {
	t.Run("group chat adds reader if not present", func(t *testing.T) {
		chatLog := &immodels.ChatLog{
			ChatType:  constants.GroupChatType,
			ReadUsers: []string{"u1", "u2"},
		}
		encoded := encodeReadRecords(chatLog, "u3")
		raw, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			t.Fatalf("decode failed: %v", err)
		}
		var users []string
		if err := json.Unmarshal(raw, &users); err != nil {
			t.Fatalf("unmarshal failed: %v", err)
		}
		want := []string{"u1", "u2", "u3"}
		if !reflect.DeepEqual(users, want) {
			t.Fatalf("got users %v, want %v", users, want)
		}
	})

	t.Run("single chat adds reader and encodes json array", func(t *testing.T) {
		chatLog := &immodels.ChatLog{
			ChatType:  constants.SingleChatType,
			ReadUsers: []string{"sender"},
		}
		encoded := encodeReadRecords(chatLog, "receiver")
		raw, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			t.Fatalf("decode failed: %v", err)
		}
		var users []string
		if err := json.Unmarshal(raw, &users); err != nil {
			t.Fatalf("unmarshal failed: %v", err)
		}
		want := []string{"sender", "receiver"}
		if !reflect.DeepEqual(users, want) {
			t.Fatalf("got users %v, want %v", users, want)
		}
	})

	t.Run("does not duplicate existing reader", func(t *testing.T) {
		chatLog := &immodels.ChatLog{
			ChatType:  constants.SingleChatType,
			ReadUsers: []string{"sender", "receiver"},
		}
		encoded := encodeReadRecords(chatLog, "receiver")
		raw, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			t.Fatalf("decode failed: %v", err)
		}
		var users []string
		if err := json.Unmarshal(raw, &users); err != nil {
			t.Fatalf("unmarshal failed: %v", err)
		}
		want := []string{"sender", "receiver"}
		if !reflect.DeepEqual(users, want) {
			t.Fatalf("got users %v, want %v", users, want)
		}
	})
}
