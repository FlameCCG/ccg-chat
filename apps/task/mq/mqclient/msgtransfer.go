/**
 * @author: dn-jinmin/dn-jinmin
 * @doc:
 */

package mqclient

import (
	"context"
	"easy-chat/ccg-chat/apps/task/mq/mq"
	"encoding/json"
	"github.com/zeromicro/go-queue/kq"
)

type MsgChatTransferClient interface {
	Push(msg *mq.MsgChatTransfer) error
}

type msgChatTransferClient struct {
	pusher *kq.Pusher
}

func NewMsgChatTransferClient(addr []string, topic string, opts ...kq.PushOption) MsgChatTransferClient {
	return &msgChatTransferClient{
		pusher: kq.NewPusher(addr, topic),
	}
}

func (c *msgChatTransferClient) Push(msg *mq.MsgChatTransfer) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	ctx, ctxCancel := context.WithTimeout(context.Background(), 5)
	defer ctxCancel()
	return c.pusher.Push(ctx, string(data))
}

type MsgReadTransferClient interface {
	Push(msg *mq.MsgMarkRead) error
}

type msgReadTransferClient struct {
	pusher *kq.Pusher
}

func NewMsgReadTransferClient(addr []string, topic string, opts ...kq.PushOption) MsgReadTransferClient {
	return &msgReadTransferClient{
		pusher: kq.NewPusher(addr, topic),
	}
}
func (c *msgReadTransferClient) Push(msg *mq.MsgMarkRead) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	ctx, ctxCancel := context.WithTimeout(context.Background(), 5)
	defer ctxCancel()
	return c.pusher.Push(ctx, string(data))
}
