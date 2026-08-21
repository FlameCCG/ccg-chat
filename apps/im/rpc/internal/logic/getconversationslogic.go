package logic

import (
	"context"
	"fmt"

	"ccg-chat/apps/im/rpc/im"
	"ccg-chat/apps/im/rpc/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
)

type GetConversationsLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewGetConversationsLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GetConversationsLogic {
	return &GetConversationsLogic{ctx: ctx, svcCtx: svcCtx, Logger: logx.WithContext(ctx)}
}

func (l *GetConversationsLogic) GetConversations(in *im.GetConversationsReq) (*im.GetConversationsResp, error) {
	rows, err := l.svcCtx.ConversationsModel.ListByUserId(l.ctx, in.GetUserId())
	if err != nil {
		return nil, fmt.Errorf("listing user conversations: %w", err)
	}
	response := &im.GetConversationsResp{ConversationList: make(map[string]*im.Conversation, len(rows))}
	rowByID := make(map[string]int, len(rows))
	ids := make([]string, 0, len(rows))
	for index, row := range rows {
		if row == nil || !row.Active || row.ConversationId == "" {
			continue
		}
		ids = append(ids, row.ConversationId)
		rowByID[row.ConversationId] = index
	}
	states, err := l.svcCtx.MessageStore.ListConversations(l.ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("loading conversation states: %w", err)
	}
	for _, state := range states {
		index, ok := rowByID[state.ConversationId]
		if !ok {
			continue
		}
		row := rows[index]
		baseSequence := row.LastReadSeq
		if joinedBase := row.JoinedSeq - 1; joinedBase > baseSequence {
			baseSequence = joinedBase
		}
		unread := state.CurrentSeq - baseSequence
		if unread < 0 {
			unread = 0
		}
		response.ConversationList[state.ConversationId] = &im.Conversation{
			ConversationId: state.ConversationId, ChatType: int32(state.ChatType),
			IsShow: row.IsShow || unread > 0, CurrentSeq: state.CurrentSeq,
			LastReadSeq: row.LastReadSeq, UnreadCount: unread,
			LatestMessage: chatLogToRPC(state.LatestMessage),
		}
	}
	return response, nil
}
