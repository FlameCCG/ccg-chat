package immodels

import (
	"encoding/json"
	"time"

	"easy-chat/ccg-chat/pkg/constants"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

var DefaultChatLogLimit int64 = 100

// CompatReadRecords returns the legacy RPC representation. For group
// messages written by the atomic $addToSet path it serializes ReadUsers so
// API clients observe concurrent read updates without reading Mongo directly.
func (c *ChatLog) CompatReadRecords() []byte {
	if c.ChatType == constants.GroupChatType && len(c.ReadUsers) > 0 {
		if data, err := json.Marshal(c.ReadUsers); err == nil {
			return data
		}
	}
	return c.ReadRecords
}

type ChatLog struct {
	ID             primitive.ObjectID `bson:"_id,omitempty" json:"id,omitempty"`
	ConversationId string             `bson:"conversationId"`
	SendId         string             `bson:"sendId"`
	RecvId         string             `bson:"recvId"`
	MsgFrom        int                `bson:"msgFrom"`
	MsgType        constants.MType    `bson:"msgType"`
	ChatType       constants.ChatType `bson:"chatType"`
	MsgContent     string             `bson:"msgContent"`
	SendTime       int64              `bson:"sendTime"`
	Status         int                `bson:"status"`
	// ReadRecords is the legacy/compat wire representation. ReadUsers is the
	// collision-free, atomically updateable store used by new writers.
	ReadRecords []byte    `bson:"readRecords,omitempty"`
	ReadUsers   []string  `bson:"readUsers,omitempty"`
	ClientMsgId string    `bson:"clientMsgId,omitempty"`
	UpdateAt    time.Time `bson:"updateAt,omitempty" json:"updateAt,omitempty"`
	CreateAt    time.Time `bson:"createAt,omitempty" json:"createAt,omitempty"`
}
