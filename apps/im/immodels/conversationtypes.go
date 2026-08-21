package immodels

import (
	"ccg-chat/pkg/constants"
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

type Conversation struct {
	ID primitive.ObjectID `bson:"_id,omitempty" json:"id,omitempty"`

	ConversationId string             `bson:"conversationId,omitempty"`
	ChatType       constants.ChatType `bson:"chatType,omitempty"`
	CurrentSeq     int64              `bson:"currentSeq"`
	MemberVersion  int64              `bson:"memberVersion"`
	LatestMessage  *ChatLog           `bson:"latestMessage,omitempty"`
	//TargetId       string             `bson:"targetId,omitempty"`
	IsShow   bool      `bson:"isShow,omitempty"`
	UpdateAt time.Time `bson:"updatedAt,omitempty" json:"updatedAt,omitempty"`
	CreateAt time.Time `bson:"createdAt,omitempty" json:"createdAt,omitempty"`
}
