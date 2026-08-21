package logic

import (
	"context"

	"ccg-chat/apps/im/rpc/im"
	"ccg-chat/apps/social/rpc/socialclient"
	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/ctxdata"
	"ccg-chat/pkg/xerr"
	pkgErr "github.com/pkg/errors"

	"ccg-chat/apps/im/api/internal/svc"
	"ccg-chat/apps/im/api/internal/types"

	"github.com/zeromicro/go-zero/core/logx"
)

type SetUpUserConversationLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

// 建立会话
func NewSetUpUserConversationLogic(ctx context.Context, svcCtx *svc.ServiceContext) *SetUpUserConversationLogic {
	return &SetUpUserConversationLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *SetUpUserConversationLogic) SetUpUserConversation(req *types.SetUpUserConversationReq) (resp *types.SetUpUserConversationResp, err error) {
	// 所有权校验：不允许任意登录用户为毫不相关的用户对创建会话记录。
	uid := ctxdata.GetUId(l.ctx)
	switch constants.ChatType(req.ChatType) {
	case constants.SingleChatType:
		if uid != req.SendId && uid != req.RecvId {
			return nil, pkgErr.Wrapf(xerr.NewForbiddenErr("只能为自己所在的会话建立会话记录"),
				"caller %s is not a participant sendId: %s recvId: %s", uid, req.SendId, req.RecvId)
		}
	case constants.GroupChatType:
		// 群会话只写入发起人自己的会话视图，发起人必须是当前用户
		if uid != req.SendId {
			return nil, pkgErr.Wrapf(xerr.NewForbiddenErr("只能为自己所在的会话建立会话记录"),
				"caller %s is not sendId: %s", uid, req.SendId)
		}
		membership, memberErr := l.svcCtx.Social.CheckGroupMember(l.ctx, &socialclient.CheckGroupMemberReq{
			GroupId: req.RecvId, UserId: uid,
		})
		if memberErr != nil || !membership.GetIsMember() {
			return nil, pkgErr.Wrapf(xerr.NewForbiddenErr("用户不属于该群组"),
				"caller %s is not member of group %s", uid, req.RecvId)
		}
	default:
		return nil, pkgErr.Wrapf(xerr.NewParamErr("无效的聊天类型"), "invalid chat type %d", req.ChatType)
	}

	_, err = l.svcCtx.SetUpUserConversation(l.ctx, &im.SetUpUserConversationReq{
		SendId:   req.SendId,
		RecvId:   req.RecvId,
		ChatType: req.ChatType,
	})
	return
}
