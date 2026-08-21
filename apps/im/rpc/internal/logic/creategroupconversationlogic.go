package logic

import (
	"context"
	"fmt"

	"ccg-chat/apps/im/rpc/im"
	"ccg-chat/apps/im/rpc/internal/svc"
	"ccg-chat/pkg/constants"
	"github.com/zeromicro/go-zero/core/logx"
)

type CreateGroupConversationLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewCreateGroupConversationLogic(ctx context.Context, svcCtx *svc.ServiceContext) *CreateGroupConversationLogic {
	return &CreateGroupConversationLogic{ctx: ctx, svcCtx: svcCtx, Logger: logx.WithContext(ctx)}
}

func (l *CreateGroupConversationLogic) CreateGroupConversation(in *im.CreateGroupConversationReq) (*im.CreateGroupConversationResp, error) {
	if in.GetGroupId() == "" || in.GetCreateId() == "" {
		return nil, fmt.Errorf("groupId and createId are required")
	}
	if _, err := l.svcCtx.MessageStore.EnsureConversation(l.ctx, in.GetGroupId(), constants.GroupChatType, 1); err != nil {
		return nil, fmt.Errorf("ensuring group conversation: %w", err)
	}
	_, err := NewSetUpUserConversationLogic(l.ctx, l.svcCtx).SetUpUserConversation(&im.SetUpUserConversationReq{
		SendId: in.GetCreateId(), RecvId: in.GetGroupId(), ChatType: int32(constants.GroupChatType),
	})
	if err != nil {
		return nil, err
	}
	return &im.CreateGroupConversationResp{}, nil
}
