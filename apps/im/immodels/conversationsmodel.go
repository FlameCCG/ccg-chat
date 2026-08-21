package immodels

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/mon"
)

const (
	userConversationsCollection = "user_conversations"
	userConversationIndexName   = "uniq_user_conversation"
	ensureIndexTimeout          = 30 * time.Second
)

var _ ConversationsModel = (*customConversationsModel)(nil)

type (
	// ConversationsModel stores one document per user and conversation pair.
	ConversationsModel interface {
		ListByUserId(ctx context.Context, userId string) ([]*UserConversation, error)
		UpsertConversation(ctx context.Context, userId string, conv *Conversation) error
		EnsureIndexes(ctx context.Context) error
	}

	customConversationsModel struct {
		conn *mon.Model
	}
)

// NewConversationsModel returns a model for the mongo collection.
func NewConversationsModel(url, db, collection string) ConversationsModel {
	return &customConversationsModel{
		conn: mon.MustNewModel(url, db, collection),
	}
}

func MustConversationsModel(url, db string) ConversationsModel {
	model := NewConversationsModel(url, db, userConversationsCollection)
	ctx, cancel := context.WithTimeout(context.Background(), ensureIndexTimeout)
	defer cancel()
	logx.Must(model.EnsureIndexes(ctx))
	return model
}

func (m *customConversationsModel) EnsureIndexes(ctx context.Context) error {
	_, err := m.conn.Indexes().CreateOne(ctx, userConversationIndex())
	return err
}

func userConversationIndex() mongo.IndexModel {
	return mongo.IndexModel{
		Keys: bson.D{
			{Key: "userId", Value: 1},
			{Key: "conversationId", Value: 1},
		},
		Options: options.Index().SetName(userConversationIndexName).SetUnique(true),
	}
}

func (m *customConversationsModel) ListByUserId(ctx context.Context, userId string) ([]*UserConversation, error) {
	if userId == "" {
		return nil, ErrInvalidUserConversation
	}

	var data []*UserConversation
	if err := m.conn.Find(ctx, &data, bson.M{"userId": userId}); err != nil {
		return nil, err
	}
	return data, nil
}

// UpsertConversation inserts the user-conversation row if it does not exist.
// Existing rows are left intact so repeated setup calls cannot reset read state.
func (m *customConversationsModel) UpsertConversation(ctx context.Context, userId string, conv *Conversation) error {
	if userId == "" || conv == nil || conv.ConversationId == "" {
		return ErrInvalidUserConversation
	}

	filter := userConversationFilter(userId, conv.ConversationId)
	update := newUserConversationUpdate(userId, conv, time.Now())
	_, err := m.conn.UpdateOne(ctx, filter, update, options.Update().SetUpsert(true))
	if !mongo.IsDuplicateKeyError(err) {
		return err
	}

	// A concurrent first insert can win after this upsert's initial match phase.
	// Retrying without upsert is idempotent because this update only uses
	// $setOnInsert.
	_, err = m.conn.UpdateOne(ctx, filter, update)
	return err
}

func userConversationFilter(userId, conversationId string) bson.M {
	return bson.M{
		"userId":         userId,
		"conversationId": conversationId,
	}
}

func newUserConversationUpdate(userId string, conv *Conversation, now time.Time) bson.M {
	return bson.M{
		"$setOnInsert": bson.M{
			"userId":         userId,
			"conversationId": conv.ConversationId,
			"chatType":       conv.ChatType,
			"isShow":         conv.IsShow,
			"joinedSeq":      conv.CurrentSeq + 1,
			"lastReadSeq":    conv.CurrentSeq,
			"active":         true,
			"createdAt":      now,
			"updatedAt":      now,
		},
		"$set": bson.M{
			"chatType":  conv.ChatType,
			"active":    true,
			"updatedAt": now,
		},
	}
}
