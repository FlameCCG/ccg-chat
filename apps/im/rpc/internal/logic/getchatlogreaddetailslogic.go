package logic

import (
	"context"
	"fmt"
	"time"

	"ccg-chat/apps/im/rpc/im"
	"ccg-chat/apps/im/rpc/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
)

type GetChatLogReadDetailsLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewGetChatLogReadDetailsLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GetChatLogReadDetailsLogic {
	return &GetChatLogReadDetailsLogic{ctx: ctx, svcCtx: svcCtx, Logger: logx.WithContext(ctx)}
}

func (l *GetChatLogReadDetailsLogic) GetChatLogReadDetails(in *im.GetChatLogReadDetailsReq) (*im.GetChatLogReadDetailsResp, error) {
	message, err := l.svcCtx.MessageStore.GetMessage(l.ctx, in.GetMsgId())
	if err != nil {
		return nil, fmt.Errorf("finding chat message: %w", err)
	}
	details, err := l.svcCtx.MessageStore.GetReadDetails(l.ctx, in.GetMsgId(), 100, 7*24*time.Hour)
	if err != nil {
		return nil, fmt.Errorf("loading read details: %w", err)
	}
	return &im.GetChatLogReadDetailsResp{
		ReadCount: details.ReadCount, UnreadCount: details.UnreadCount,
		ReadUserIds: details.ReadUserIDs, UnreadUserIds: details.UnreadUserIDs,
		DetailAvailable: details.DetailAvailable, Message: chatLogToRPC(message),
	}, nil
}
