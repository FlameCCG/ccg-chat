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
}

type kafkaPusher interface {
	Push(ctx context.Context, value string) error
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
		pusher:  kq.NewPusher(addr, topic),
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

type MsgReadTransferClient interface {
	Push(ctx context.Context, msg *mq.MsgMarkRead) error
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
		pusher:  kq.NewPusher(addr, topic),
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
