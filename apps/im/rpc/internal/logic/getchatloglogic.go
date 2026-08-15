package logic

import (
	"context"
	"easy-chat/ccg-chat/pkg/xerr"
	"github.com/pkg/errors"

	"easy-chat/ccg-chat/apps/im/rpc/im"
	"easy-chat/ccg-chat/apps/im/rpc/internal/svc"

	"github.com/zeromicro/go-zero/core/logx"
)

type GetChatLogLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewGetChatLogLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GetChatLogLogic {
	return &GetChatLogLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

// 获取会话记录
func (l *GetChatLogLogic) GetChatLog(in *im.GetChatLogReq) (*im.GetChatLogResp, error) {
	// 根据id
	if in.MsgId != "" {
		chatLog, err := l.svcCtx.ChatLogModel.FindOne(l.ctx, in.MsgId)
		if err != nil {
			return nil, errors.Wrapf(xerr.NewDBErr(), "find chatlog by msgId err: %v,req: %v", err, in)
		}
		return &im.GetChatLogResp{List: []*im.ChatLog{
			{
				Id:             chatLog.ID.Hex(),
				ConversationId: chatLog.ConversationId,
				SendId:         chatLog.SendId,
				RecvId:         chatLog.RecvId,
				MsgType:        int32(chatLog.MsgType),
				MsgContent:     chatLog.MsgContent,
				ChatType:       int32(chatLog.ChatType),
				SendTime:       chatLog.SendTime,
				ReadRecords:    chatLog.CompatReadRecords(),
			},
		}}, nil
	}
	// 根据时间段查询
	chatLogs, err := l.svcCtx.ChatLogModel.ListBySendTime(l.ctx, in.ConversationId, in.StartSendTime, in.EndSendTime, in.Count)
	if err != nil {
		return nil, errors.Wrapf(xerr.NewDBErr(), "find chatlog by ListBySendTime err: %v,req: %v", err, in)
	}
	res := make([]*im.ChatLog, 0, len(chatLogs))
	for _, chatLog := range chatLogs {
		res = append(res, &im.ChatLog{
			Id:             chatLog.ID.Hex(),
			ConversationId: chatLog.ConversationId,
			SendId:         chatLog.SendId,
			RecvId:         chatLog.RecvId,
			MsgType:        int32(chatLog.MsgType),
			MsgContent:     chatLog.MsgContent,
			ChatType:       int32(chatLog.ChatType),
			SendTime:       chatLog.SendTime,
			ReadRecords:    chatLog.CompatReadRecords(),
		})
	}
	return &im.GetChatLogResp{List: res}, nil
}
