package logic

import (
	"context"
	"easy-chat/ccg-chat/apps/im/immodels"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/xerr"
	"errors"
	pkgErrors "github.com/pkg/errors"

	"easy-chat/ccg-chat/apps/im/rpc/im"
	"easy-chat/ccg-chat/apps/im/rpc/internal/svc"

	"github.com/zeromicro/go-zero/core/logx"
)

type CreateGroupConversationLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewCreateGroupConversationLogic(ctx context.Context, svcCtx *svc.ServiceContext) *CreateGroupConversationLogic {
	return &CreateGroupConversationLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *CreateGroupConversationLogic) CreateGroupConversation(in *im.CreateGroupConversationReq) (*im.CreateGroupConversationResp, error) {
	res := &im.CreateGroupConversationResp{}
	_, err := l.svcCtx.ConversationModel.FindOne(l.ctx, in.GroupId)
	if err != nil && !errors.Is(err, immodels.ErrNotFound) {
		return nil, pkgErrors.Wrapf(xerr.NewDBErr(), "CreateGroupConversation FindOne err: %v,req: %v", err, in)
	}
	err = l.svcCtx.ConversationModel.Insert(l.ctx, &immodels.Conversation{
		ConversationId: in.GroupId,
		ChatType:       constants.GroupChatType,
	})
	if err != nil {
		return nil, pkgErrors.Wrapf(xerr.NewDBErr(), "ConversationModel Insert err: %v,req: %v", err, in)
	}
	_, err = NewSetUpUserConversationLogic(l.ctx, l.svcCtx).SetUpUserConversation(&im.SetUpUserConversationReq{
		SendId:   in.CreateId,
		RecvId:   in.GroupId,
		ChatType: int32(constants.GroupChatType),
	})
	return res, err
}
