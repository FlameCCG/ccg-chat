package msgTransfer

import (
	"context"
	"easy-chat/ccg-chat/apps/im/ws/websocket"
	"easy-chat/ccg-chat/apps/im/ws/ws"
	"easy-chat/ccg-chat/apps/social/rpc/social"
	"easy-chat/ccg-chat/apps/task/mq/internal/svc"
	"easy-chat/ccg-chat/pkg/constants"
	"errors"
	"github.com/zeromicro/go-zero/core/logx"
)

type baseMsgTransfer struct {
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewBaseMsgTransfer(ctx *svc.ServiceContext) *baseMsgTransfer {
	return &baseMsgTransfer{
		svcCtx: ctx,
		Logger: logx.WithContext(context.Background()),
	}
}

func (m *baseMsgTransfer) Transfer(ctx context.Context, data *ws.Push) error {
	switch data.ChatType {
	case constants.GroupChatType:
		return m.group(ctx, data)
	case constants.SingleChatType:
		return m.single(ctx, data)
	default:
		return errors.New("unsupported chat type")
	}
}

func (m *baseMsgTransfer) single(ctx context.Context, data *ws.Push) error {
	return m.svcCtx.WsClient.Send(websocket.Message{
		FrameType: websocket.FrameData,
		Method:    "push",
		FormId:    constants.SYSTEM_ROOT_UID,
		Data:      data,
	})
}

func (m *baseMsgTransfer) group(ctx context.Context, data *ws.Push) error {
	// 查询群的成员
	users, err := m.svcCtx.Social.GroupUsers(ctx, &social.GroupUsersReq{GroupId: data.RecvId})
	if err != nil {
		return err
	}
	data.RecvIds = make([]string, 0, len(users.List))
	for _, member := range users.List {
		if member.UserId == data.SendId {
			continue
		}
		data.RecvIds = append(data.RecvIds, member.UserId)
	}
	// 推送消息
	return m.svcCtx.WsClient.Send(websocket.Message{
		FrameType: websocket.FrameData,
		Method:    "push",
		FormId:    constants.SYSTEM_ROOT_UID,
		Data:      data,
	})
}
