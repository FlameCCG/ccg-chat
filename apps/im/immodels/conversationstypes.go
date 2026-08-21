package immodels

import (
	"time"

	"ccg-chat/pkg/constants"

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
	JoinedSeq      int64              `bson:"joinedSeq"`
	LastReadSeq    int64              `bson:"lastReadSeq"`
	Active         bool               `bson:"active"`
	IsShow         bool               `bson:"isShow,omitempty"`

	UpdateAt time.Time `bson:"updatedAt,omitempty" json:"updatedAt,omitempty"`
	CreateAt time.Time `bson:"createdAt,omitempty" json:"createdAt,omitempty"`
}
