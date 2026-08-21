package ws

import "ccg-chat/pkg/constants"

type (
	Msg struct {
		MsgId           string          `mapstructure:"msgId" json:"msgId"`
		constants.MType `mapstructure:"mType" json:"mType"`
		Content         string          `mapstructure:"content" json:"content"`
		Seq             int64           `mapstructure:"seq" json:"seq"`
	}
	Chat struct {
		ConversationId     string             `mapstructure:"conversationId" json:"conversationId"` // 聊天对话ID
		SendId             string             `mapstructure:"sendId" json:"sendId"`                 // 发送者ID
		RecvId             string             `mapstructure:"recvId" json:"recvId"`                 // 接收者ID
		constants.ChatType `mapstructure:"chatType" json:"chatType"`                             // 聊天类型
		Msg                Msg                `mapstructure:"msg" json:"msg"`                       // 消息内容
		ClientMsgId        string             `mapstructure:"clientMsgId" json:"clientMsgId"`
		SendTime           int64              `mapstructure:"sendTime" json:"sendTime"`             // 发送时间
	}
	Push struct {
		ConversationId        string                `mapstructure:"conversationId" json:"conversationId"`
		constants.ChatType    `mapstructure:"chatType" json:"chatType"`
		constants.MType       `mapstructure:"mType" json:"mType"`
		SendId                string                `mapstructure:"sendId" json:"sendId"`
		RecvId                string                `mapstructure:"recvId" json:"recvId"`
		MsgId                 string                `mapstructure:"msgId" json:"msgId"`
		Seq                   int64                 `mapstructure:"seq" json:"seq"`
		SendTime              int64                 `mapstructure:"sendTime" json:"sendTime"`
		constants.ContentType `mapstructure:"contentType" json:"contentType"`
		Content               string                `mapstructure:"content" json:"content"`
	}
	MarkRead struct {
		constants.ChatType `mapstructure:"chatType" json:"chatType"`
		RecvId             string             `mapstructure:"recvId" json:"recvId"`
		ConversationId     string             `mapstructure:"conversationId" json:"conversationId"`
		LastReadSeq        int64              `mapstructure:"lastReadSeq" json:"lastReadSeq"`
	}
	// ChatReceipt is the business-level ack sent by the WS gateway after
	// Kafka accepts the message (accepted) and by the task-mq consumer after
	// Mongo persists it (persisted).
	ChatReceipt struct {
		ClientMsgId    string `mapstructure:"clientMsgId" json:"clientMsgId"`
		ConversationId string `mapstructure:"conversationId" json:"conversationId"`
		SendId         string `mapstructure:"sendId,omitempty" json:"sendId,omitempty"`
		MsgId          string `mapstructure:"msgId,omitempty" json:"msgId,omitempty"`
		Seq            int64  `mapstructure:"seq,omitempty" json:"seq,omitempty"`
		Status         string `mapstructure:"status" json:"status"`
	}
	ReadCursorAdvanced struct {
		ConversationId string `mapstructure:"conversationId" json:"conversationId"`
		UserId         string `mapstructure:"userId" json:"userId"`
		LastReadSeq    int64  `mapstructure:"lastReadSeq" json:"lastReadSeq"`
	}
)
