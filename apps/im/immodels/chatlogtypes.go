package immodels

import (
	"time"

	"ccg-chat/pkg/constants"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

var DefaultChatLogLimit int64 = 100

type ChatLog struct {
	ID             primitive.ObjectID `bson:"_id,omitempty" json:"id,omitempty"`
	ConversationId string             `bson:"conversationId"`
	SendId         string             `bson:"sendId"`
	RecvId         string             `bson:"recvId"`
	MsgFrom        int                `bson:"msgFrom"`
	MsgType        constants.MType    `bson:"msgType"`
	ChatType       constants.ChatType `bson:"chatType"`
	Seq            int64              `bson:"seq"`
	PayloadHash    string             `bson:"payloadHash"`
	MsgContent     string             `bson:"msgContent"`
	SendTime       int64              `bson:"sendTime"`
	Status         int                `bson:"status"`
	ClientMsgId    string             `bson:"clientMsgId,omitempty"`
	UpdateAt       time.Time          `bson:"updatedAt,omitempty" json:"updatedAt,omitempty"`
	CreateAt       time.Time          `bson:"createdAt,omitempty" json:"createdAt,omitempty"`
}
