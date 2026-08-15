package immodels

import (
	"context"
	"time"

	"github.com/zeromicro/go-zero/core/stores/mon"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/options"
)

var _ ChatLogModel = (*customChatLogModel)(nil)

type (
	// ChatLogModel is an interface to be customized, add more methods here,
	// and implement the added methods in customChatLogModel.
	ChatLogModel interface {
		chatLogModel
		// InsertUnique persists data once for the caller+clientMsgId pair.
		// On retries it returns inserted=false and the previously stored
		// document, so callers must not increment conversation counters
		// again.
		InsertUnique(ctx context.Context, data *ChatLog) (inserted bool, chatLog *ChatLog, err error)
	}

	customChatLogModel struct {
		*defaultChatLogModel
	}
)

// NewChatLogModel returns a model for the mongo.
func NewChatLogModel(url, db, collection string) ChatLogModel {
	conn := mon.MustNewModel(url, db, collection)
	return &customChatLogModel{
		defaultChatLogModel: newDefaultChatLogModel(conn),
	}
}

func MustChatLogModel(url, db string) ChatLogModel {
	return NewChatLogModel(url, db, "chat_log")
}

func idempotentChatLogFilter(sendId, clientMsgId string) bson.M {
	return bson.M{
		"sendId":      sendId,
		"clientMsgId": clientMsgId,
	}
}

func (m *customChatLogModel) InsertUnique(ctx context.Context, data *ChatLog) (bool, *ChatLog, error) {
	if data.ID.IsZero() {
		data.ID = primitive.NewObjectID()
		data.CreateAt = time.Now()
		data.UpdateAt = time.Now()
	}
	if data.ClientMsgId == "" {
		if err := m.defaultChatLogModel.Insert(ctx, data); err != nil {
			return false, nil, err
		}
		return true, data, nil
	}

	filter := idempotentChatLogFilter(data.SendId, data.ClientMsgId)
	res, err := m.conn.UpdateOne(ctx, filter, bson.M{"$setOnInsert": data}, options.Update().SetUpsert(true))
	if err != nil {
		return false, nil, err
	}
	if res.UpsertedCount == 1 {
		return true, data, nil
	}

	var existing ChatLog
	if err := m.conn.FindOne(ctx, &existing, filter); err != nil {
		return false, nil, err
	}
	return false, &existing, nil
}
