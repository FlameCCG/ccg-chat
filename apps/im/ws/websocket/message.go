package websocket

import "time"

type FrameType uint8

const (
	FrameData  FrameType = 0x0
	FramePing  FrameType = 0x1
	FrameAck   FrameType = 0x2
	FrameNoAck FrameType = 0x3
	FrameErr   FrameType = 0x9
)

type Message struct {
	FrameType `json:"frameType"` // 消息的类型，0x0表示数据帧，0x1表示ping帧，0x9表示错误帧
	Id        string             `json:"id"` // 消息的ID
	AckSeq    int                `json:"ackSeq"`
	ackTime   time.Time          `json:"ackTime"`
	errCount  int                `json:"errCount"`
	Method    string             `json:"method"` // 调用的方法名
	FormId    string             `json:"formId"`
	Data      interface{}        `json:"data"` // 消息
}

func NewMessage(formId string, data interface{}) *Message {
	return &Message{
		FrameType: FrameData,
		FormId:    formId,
		Data:      data,
	}
}

func NewErrMessage(err error) *Message {
	return &Message{FrameType: FrameErr, Data: err.Error()}
}
