package immodels

import (
	"time"

	"easy-chat/ccg-chat/pkg/constants"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

// UserConversation is one user's view of one conversation. Keeping each view
// in its own document avoids the 16 MiB BSON limit of the former aggregate
// document.
type UserConversation struct {
	ID primitive.ObjectID `bson:"_id,omitempty" json:"id,omitempty"`

	UserId         string             `bson:"userId"`
	ConversationId string             `bson:"conversationId"`
	ChatType       constants.ChatType `bson:"chatType,omitempty"`
	IsShow         bool               `bson:"isShow,omitempty"`
	Total          int                `bson:"total,omitempty"`
	Seq            int64              `bson:"seq"`
	Msg            *ChatLog           `bson:"msg,omitempty"`

	UpdateAt time.Time `bson:"updateAt,omitempty" json:"updateAt,omitempty"`
	CreateAt time.Time `bson:"createAt,omitempty" json:"createAt,omitempty"`
}
