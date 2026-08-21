package immodels

import (
	"errors"
	"testing"
	"time"

	"ccg-chat/pkg/constants"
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
		CurrentSeq:     9,
	}, now)
	if len(update) != 2 {
		t.Fatalf("setup update must contain insert and active-state updates: %#v", update)
	}
	setOnInsert, ok := update["$setOnInsert"].(bson.M)
	if !ok {
		t.Fatalf("missing $setOnInsert: %#v", update)
	}
	if setOnInsert["userId"] != "u1" || setOnInsert["conversationId"] != "c1" {
		t.Fatalf("unexpected identity fields: %#v", setOnInsert)
	}
	if setOnInsert["joinedSeq"] != int64(10) || setOnInsert["lastReadSeq"] != int64(9) {
		t.Fatalf("unexpected initial state: %#v", setOnInsert)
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
