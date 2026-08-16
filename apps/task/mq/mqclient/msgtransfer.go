package mqclient

import (
	"context"
	"encoding/json"
	"time"

	"easy-chat/ccg-chat/apps/task/mq/mq"
	"github.com/zeromicro/go-queue/kq"
)

const defaultPushTimeout = 5 * time.Second

type PushOptions func(*pushOptions)

type pushOptions struct {
	timeout time.Duration
}

// WithPushTimeout sets the Kafka push timeout. The caller-supplied context
// is always propagated and bounded by this timeout.
func WithPushTimeout(timeout time.Duration) PushOptions {
	return func(o *pushOptions) {
		if timeout > 0 {
			o.timeout = timeout
		}
	}
}

type MsgChatTransferClient interface {
	Push(ctx context.Context, msg *mq.MsgChatTransfer) error
	// Close 释放底层 Kafka 生产者；停机时调用，避免在途写入被静默丢弃。
	Close() error
}

type kafkaPusher interface {
	Push(ctx context.Context, value string) error
}

// closer 由 kq.Pusher 实现；实现为可选断言以便测试注入 fake pusher。
type closer interface {
	Close() error
}

type msgChatTransferClient struct {
	pusher  kafkaPusher
	timeout time.Duration
}

func NewMsgChatTransferClient(addr []string, topic string, opts ...PushOptions) MsgChatTransferClient {
	o := &pushOptions{timeout: defaultPushTimeout}
	for _, opt := range opts {
		opt(o)
	}
	return &msgChatTransferClient{
		// 同步推送：Push 返回 nil 必须代表 Kafka 已接受写入，网关据此回
		// conversation.accepted 回执才可信。异步缓冲模式下写失败只打日志，
		// 会造成"已确认但消息实际丢失"。
		pusher:  kq.NewPusher(addr, topic, kq.WithSyncPush()),
		timeout: o.timeout,
	}
}

func (c *msgChatTransferClient) Push(ctx context.Context, msg *mq.MsgChatTransfer) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return c.pusher.Push(ctx, string(data))
}

func (c *msgChatTransferClient) Close() error {
	if cl, ok := c.pusher.(closer); ok {
		return cl.Close()
	}
	return nil
}

type MsgReadTransferClient interface {
	Push(ctx context.Context, msg *mq.MsgMarkRead) error
	Close() error
}

type msgReadTransferClient struct {
	pusher  kafkaPusher
	timeout time.Duration
}

func NewMsgReadTransferClient(addr []string, topic string, opts ...PushOptions) MsgReadTransferClient {
	o := &pushOptions{timeout: defaultPushTimeout}
	for _, opt := range opts {
		opt(o)
	}
	return &msgReadTransferClient{
		// 同步推送，理由同 NewMsgChatTransferClient。
		pusher:  kq.NewPusher(addr, topic, kq.WithSyncPush()),
		timeout: o.timeout,
	}
}

func (c *msgReadTransferClient) Push(ctx context.Context, msg *mq.MsgMarkRead) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return c.pusher.Push(ctx, string(data))
}

func (c *msgReadTransferClient) Close() error {
	if cl, ok := c.pusher.(closer); ok {
		return cl.Close()
	}
	return nil
}
