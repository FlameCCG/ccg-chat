package imcontract

import "ccg-chat/pkg/constants"

const (
	EventTypeMessageDelivery    = "message.delivery"
	EventTypeReadCursorAdvanced = "read_cursor.advanced"

	MembershipEventJoined  = "joined"
	MembershipEventRemoved = "removed"
)

type ChatCommand struct {
	ConversationID string             `json:"conversationId" bson:"conversationId"`
	ChatType       constants.ChatType `json:"chatType" bson:"chatType"`
	SendID         string             `json:"sendId" bson:"sendId"`
	RecvID         string             `json:"recvId" bson:"recvId"`
	ClientMsgID    string             `json:"clientMsgId" bson:"clientMsgId"`
	MessageType    constants.MType    `json:"messageType" bson:"messageType"`
	Content        string             `json:"content" bson:"content"`
	SendTime       int64              `json:"sendTime" bson:"sendTime"`
	MemberVersion  int64              `json:"memberVersion,omitempty" bson:"memberVersion,omitempty"`
}

type DeliveryEvent struct {
	EventID        string             `json:"eventId" bson:"eventId"`
	MessageID      string             `json:"msgId" bson:"msgId"`
	ConversationID string             `json:"conversationId" bson:"conversationId"`
	Sequence       int64              `json:"seq" bson:"seq"`
	ChatType       constants.ChatType `json:"chatType" bson:"chatType"`
	SendID         string             `json:"sendId" bson:"sendId"`
	RecvID         string             `json:"recvId" bson:"recvId"`
	ClientMsgID    string             `json:"clientMsgId" bson:"clientMsgId"`
	MessageType    constants.MType    `json:"messageType" bson:"messageType"`
	Content        string             `json:"content" bson:"content"`
	SendTime       int64              `json:"sendTime" bson:"sendTime"`
	MemberVersion  int64              `json:"memberVersion,omitempty" bson:"memberVersion,omitempty"`
}

type ReadCommand struct {
	ConversationID string             `json:"conversationId" bson:"conversationId"`
	ChatType       constants.ChatType `json:"chatType" bson:"chatType"`
	UserID         string             `json:"userId" bson:"userId"`
	LastReadSeq    int64              `json:"lastReadSeq" bson:"lastReadSeq"`
}

type ReadCursorAdvanced struct {
	EventID        string             `json:"eventId" bson:"eventId"`
	ConversationID string             `json:"conversationId" bson:"conversationId"`
	UserID         string             `json:"userId" bson:"userId"`
	LastReadSeq    int64              `json:"lastReadSeq" bson:"lastReadSeq"`
	ChatType       constants.ChatType `json:"chatType" bson:"chatType"`
}

type MembershipEvent struct {
	EventID       string `json:"eventId"`
	GroupID       string `json:"groupId"`
	UserID        string `json:"userId"`
	EventType     string `json:"eventType"`
	MemberVersion int64  `json:"memberVersion"`
}
