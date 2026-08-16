package immodels

import (
	"errors"
	"testing"
	"time"

	"easy-chat/ccg-chat/pkg/constants"
	"go.mongodb.org/mongo-driver/bson"
)

func TestUserConversationFilterUsesCompoundIdentity(t *testing.T) {
	t.Parallel()

	filter := userConversationFilter("u1", "conversation.with.$characters")
	if filter["userId"] != "u1" || filter["conversationId"] != "conversation.with.$characters" {
		t.Fatalf("unexpected compound filter: %#v", filter)
	}
	if len(filter) != 2 {
		t.Fatalf("filter contains extra identity fields: %#v", filter)
	}
}

func TestUserConversationIndexIsCompoundUnique(t *testing.T) {
	t.Parallel()

	index := userConversationIndex()
	keys, ok := index.Keys.(bson.D)
	if !ok {
		t.Fatalf("unexpected key type: %T", index.Keys)
	}
	wantKeys := bson.D{{Key: "userId", Value: 1}, {Key: "conversationId", Value: 1}}
	if len(keys) != len(wantKeys) || keys[0] != wantKeys[0] || keys[1] != wantKeys[1] {
		t.Fatalf("unexpected index keys: %#v", keys)
	}
	if index.Options == nil || index.Options.Name == nil || *index.Options.Name != userConversationIndexName {
		t.Fatalf("unexpected index name: %#v", index.Options)
	}
	if index.Options.Unique == nil || !*index.Options.Unique {
		t.Fatalf("index must be unique: %#v", index.Options)
	}
}

func TestNewUserConversationUpdateDoesNotResetExistingState(t *testing.T) {
	t.Parallel()

	now := time.Unix(100, 0)
	update := newUserConversationUpdate("u1", &Conversation{
		ConversationId: "c1",
		ChatType:       constants.SingleChatType,
		IsShow:         true,
		Total:          3,
		Seq:            9,
	}, now)
	if len(update) != 1 {
		t.Fatalf("setup update must only contain $setOnInsert: %#v", update)
	}
	setOnInsert, ok := update["$setOnInsert"].(bson.M)
	if !ok {
		t.Fatalf("missing $setOnInsert: %#v", update)
	}
	if setOnInsert["userId"] != "u1" || setOnInsert["conversationId"] != "c1" {
		t.Fatalf("unexpected identity fields: %#v", setOnInsert)
	}
	if setOnInsert["total"] != 3 || setOnInsert["seq"] != int64(9) {
		t.Fatalf("unexpected initial state: %#v", setOnInsert)
	}
}

func TestUpdateUserConversationUpdateUsesRowFields(t *testing.T) {
	t.Parallel()

	now := time.Unix(100, 0)
	update := updateUserConversationUpdate("u1", &Conversation{
		ConversationId: "c1",
		ChatType:       constants.GroupChatType,
		IsShow:         true,
		Total:          4,
		Seq:            11,
	}, now)

	inc, ok := update["$inc"].(bson.M)
	if !ok || inc["total"] != 4 {
		t.Fatalf("total must be incremented on the row: %#v", update)
	}
	set, ok := update["$set"].(bson.M)
	if !ok || set["seq"] != int64(11) || set["isShow"] != true {
		t.Fatalf("row fields must be replaced: %#v", update)
	}
	for key := range set {
		if key == "conversationList" {
			t.Fatalf("legacy aggregate path must not be written: %#v", update)
		}
	}
}

func TestConversationsModelRejectsInvalidIdentityBeforeIO(t *testing.T) {
	t.Parallel()

	model := &customConversationsModel{}
	tests := []struct {
		name string
		run  func() error
	}{
		{
			name: "empty setup user",
			run: func() error {
				return model.UpsertConversation(t.Context(), "", &Conversation{ConversationId: "c1"})
			},
		},
		{
			name: "empty setup conversation",
			run: func() error {
				return model.UpsertConversation(t.Context(), "u1", &Conversation{})
			},
		},
		{
			name: "nil update row",
			run: func() error {
				return model.UpdateConversations(t.Context(), "u1", []*Conversation{nil})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if err := tt.run(); !errors.Is(err, ErrInvalidUserConversation) {
				t.Fatalf("got %v, want ErrInvalidUserConversation", err)
			}
		})
	}
}
