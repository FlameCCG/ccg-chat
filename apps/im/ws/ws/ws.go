package ws

import "easy-chat/ccg-chat/pkg/constants"

type (
	Msg struct {
		MsgId           string `mapstructure:"msgId"`
		constants.MType `mapstructure:"mType"`
		Content         string            `mapstructure:"content"`
		ReadRecords     map[string]string `mapstructure:"readRecords"`
	}
	Chat struct {
		ConversationId     string                    `mapstructure:"conversationId"` // 聊天对话ID
		SendId             string                    `mapstructure:"sendId"`         // 发送者ID
		RecvId             string                    `mapstructure:"recvId"`         // 接收者ID
		constants.ChatType `mapstructure:"chatType"` // 聊天类型
		Msg                `mapstructure:"msg"`      // 消息内容
		SendTime           int64                     `mapstructure:"sendTime"` // 发送时间
	}
	Push struct {
		ConversationId        string `mapstructure:"conversationId"`
		constants.ChatType    `mapstructure:"chatType"`
		constants.MType       `mapstructure:"mType"`
		SendId                string            `mapstructure:"sendId"`
		RecvId                string            `mapstructure:"recvId"`
		RecvIds               []string          `mapstructure:"recvIds"`
		MsgId                 string            `mapstructure:"msgId"`
		SendTime              int64             `mapstructure:"sendTime"`
		ReadRecords           map[string]string `mapstructure:"readRecords"`
		constants.ContentType `mapstructure:"contentType"`
		Content               string `mapstructure:"content"`
	}
	MarkRead struct {
		constants.ChatType `mapstructure:"chatType"`
		RecvId             string   `mapstructure:"recvId"`
		ConversationId     string   `mapstructure:"conversationId"`
		MsgIds             []string `mapstructure:"msgIds"`
	}
	// ChatReceipt is the business-level ack sent by the WS gateway after
	// Kafka accepts the message (accepted) and by the task-mq consumer after
	// Mongo persists it (persisted).
	ChatReceipt struct {
		ClientMsgId    string `mapstructure:"clientMsgId" json:"clientMsgId"`
		ConversationId string `mapstructure:"conversationId" json:"conversationId"`
		SendId         string `mapstructure:"sendId,omitempty" json:"sendId,omitempty"`
		MsgId          string `mapstructure:"msgId,omitempty" json:"msgId,omitempty"`
		Status         string `mapstructure:"status" json:"status"`
	}
)
