package logic

import (
	"context"
	"fmt"

	"ccg-chat/apps/im/immodels"
	"ccg-chat/apps/im/rpc/im"
	"ccg-chat/apps/im/rpc/internal/svc"
	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/wuid"
	"github.com/zeromicro/go-zero/core/logx"
)

type SetUpUserConversationLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewSetUpUserConversationLogic(ctx context.Context, svcCtx *svc.ServiceContext) *SetUpUserConversationLogic {
	return &SetUpUserConversationLogic{ctx: ctx, svcCtx: svcCtx, Logger: logx.WithContext(ctx)}
}

func (l *SetUpUserConversationLogic) SetUpUserConversation(in *im.SetUpUserConversationReq) (*im.SetUpUserConversationResp, error) {
	chatType := constants.ChatType(in.GetChatType())
	var conversationID string
	switch chatType {
	case constants.SingleChatType:
		conversationID = wuid.CombineId(in.GetSendId(), in.GetRecvId())
	case constants.GroupChatType:
		conversationID = in.GetRecvId()
	default:
		return nil, fmt.Errorf("invalid chat type %d", in.GetChatType())
	}
	conversation, err := l.svcCtx.MessageStore.EnsureConversation(l.ctx, conversationID, chatType, 0)
	if err != nil {
		return nil, fmt.Errorf("ensuring conversation: %w", err)
	}
	if err := l.upsertUser(in.GetSendId(), conversation, true); err != nil {
		return nil, err
	}
	if chatType == constants.SingleChatType {
		if err := l.upsertUser(in.GetRecvId(), conversation, false); err != nil {
			return nil, err
		}
	}
	return &im.SetUpUserConversationResp{}, nil
}

func (l *SetUpUserConversationLogic) upsertUser(userID string, conversation *immodels.Conversation, isShow bool) error {
	view := *conversation
	view.IsShow = isShow
	if err := l.svcCtx.ConversationsModel.UpsertConversation(l.ctx, userID, &view); err != nil {
		return fmt.Errorf("upserting user conversation: %w", err)
	}
	return nil
}
