package logic

import (
	"context"
	"fmt"

	"ccg-chat/apps/im/immodels"
	"ccg-chat/apps/im/rpc/im"
	"ccg-chat/apps/im/rpc/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
)

type GetChatLogLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewGetChatLogLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GetChatLogLogic {
	return &GetChatLogLogic{ctx: ctx, svcCtx: svcCtx, Logger: logx.WithContext(ctx)}
}

func (l *GetChatLogLogic) GetChatLog(in *im.GetChatLogReq) (*im.GetChatLogResp, error) {
	if in.GetMsgId() != "" {
		message, err := l.svcCtx.MessageStore.GetMessage(l.ctx, in.GetMsgId())
		if err != nil {
			return nil, fmt.Errorf("finding chat message: %w", err)
		}
		return &im.GetChatLogResp{List: []*im.ChatLog{chatLogToRPC(message)}}, nil
	}
	history, err := l.svcCtx.MessageStore.ListHistory(l.ctx, in.GetConversationId(), in.GetBeforeSeq(), in.GetLimit())
	if err != nil {
		return nil, fmt.Errorf("listing chat history: %w", err)
	}
	messages := make([]*im.ChatLog, 0, len(history.List))
	for _, message := range history.List {
		messages = append(messages, chatLogToRPC(message))
	}
	return &im.GetChatLogResp{
		List: messages, CurrentSeq: history.CurrentSeq,
		NextBeforeSeq: history.NextBeforeSeq, HasMore: history.HasMore,
	}, nil
}

func chatLogToRPC(message *immodels.ChatLog) *im.ChatLog {
	if message == nil {
		return nil
	}
	return &im.ChatLog{
		Id: message.ID.Hex(), ConversationId: message.ConversationId,
		SendId: message.SendId, RecvId: message.RecvId,
		MsgType: int32(message.MsgType), MsgContent: message.MsgContent,
		ChatType: int32(message.ChatType), SendTime: message.SendTime, Seq: message.Seq,
	}
}
