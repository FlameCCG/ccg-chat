//go:build integration

package immodels

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/imcontract"
	"github.com/zeromicro/go-zero/core/stores/mon"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readpref"
)

func TestMessageStoreTransactionSequenceAndIdempotency(t *testing.T) {
	store, database := integrationMessageStore(t)
	if err := store.EnsureIndexes(t.Context()); err != nil {
		t.Fatal(err)
	}
	command := &imcontract.ChatCommand{
		ConversationID: "group-1", ChatType: constants.GroupChatType,
		SendID: "user-1", RecvID: "group-1", ClientMsgID: "client-1",
		MessageType: constants.TextMType, Content: "hello", MemberVersion: 1,
	}
	first, err := store.PersistMessage(t.Context(), command)
	if err != nil {
		t.Fatal(err)
	}
	if first.ChatLog.Seq != 1 || first.Duplicate {
		t.Fatalf("first result = %#v", first)
	}
	duplicate, err := store.PersistMessage(t.Context(), command)
	if err != nil || !duplicate.Duplicate || duplicate.ChatLog.ID != first.ChatLog.ID {
		t.Fatalf("duplicate result=%#v err=%v", duplicate, err)
	}
	conflict := *command
	conflict.Content = "different"
	if _, err := store.PersistMessage(t.Context(), &conflict); !errors.Is(err, ErrClientMessageConflict) {
		t.Fatalf("conflict error = %v", err)
	}
	second := *command
	second.ClientMsgID = "client-2"
	if result, err := store.PersistMessage(t.Context(), &second); err != nil || result.ChatLog.Seq != 2 {
		t.Fatalf("second result=%#v err=%v", result, err)
	}
	assertDocumentCount(t, database.Collection("chat_log"), 2)
	var conversation Conversation
	if err := database.Collection("conversation").FindOne(t.Context(), bson.M{"conversationId": "group-1"}).Decode(&conversation); err != nil {
		t.Fatal(err)
	}
	if conversation.CurrentSeq != 2 || conversation.LatestMessage == nil || conversation.LatestMessage.Seq != 2 {
		t.Fatalf("conversation = %#v", conversation)
	}
}

func integrationMessageStore(t *testing.T) (MessageStore, *mongo.Database) {
	t.Helper()
	uri := os.Getenv("MONGO_TEST_URI")
	if uri == "" {
		uri = "mongodb://root:ccg-chat@127.0.0.1:47017/?authSource=admin&replicaSet=rs0&directConnection=true"
	}
	client, err := mongo.Connect(t.Context(), options.Client().ApplyURI(uri))
	if err != nil {
		t.Skipf("skipping integration test, mongo connect err: %v", err)
	}
	pingCtx, cancel := contextWithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := client.Ping(pingCtx, readpref.Primary()); err != nil {
		t.Skipf("skipping integration test, mongo unreachable: %v", err)
	}
	dbName := "ccg_chat_test"
	database := client.Database(dbName)
	_ = database.Drop(t.Context())
	t.Cleanup(func() {
		_ = database.Drop(t.Context())
		_ = client.Disconnect(t.Context())
	})
	return NewMessageStore(uri, dbName), database
}

func mustMonModel(t *testing.T, db, collection string) *mon.Model {
	t.Helper()
	uri := os.Getenv("MONGO_TEST_URI")
	if uri == "" {
		uri = "mongodb://root:ccg-chat@127.0.0.1:47017/?authSource=admin&replicaSet=rs0&directConnection=true"
	}
	return mon.MustNewModel(uri, db, collection)
}

func assertDocumentCount(t *testing.T, collection *mongo.Collection, want int64) {
	t.Helper()
	count, err := collection.CountDocuments(t.Context(), bson.M{})
	if err != nil {
		t.Fatalf("count documents on %s: %v", collection.Name(), err)
	}
	if count != want {
		t.Fatalf("%s count = %d, want %d", collection.Name(), count, want)
	}
}

func contextWithTimeout(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, timeout)
}
