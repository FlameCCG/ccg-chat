package logic

import (
	"context"
	"strings"

	"ccg-chat/apps/im/api/internal/svc"
	"ccg-chat/apps/im/api/internal/types"
	"ccg-chat/apps/im/rpc/imclient"
	"ccg-chat/apps/social/rpc/socialclient"
	"ccg-chat/pkg/ctxdata"
	"ccg-chat/pkg/xerr"
	"github.com/jinzhu/copier"
	"github.com/zeromicro/go-zero/core/logx"
)

type GetChatLogLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewGetChatLogLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GetChatLogLogic {
	return &GetChatLogLogic{Logger: logx.WithContext(ctx), ctx: ctx, svcCtx: svcCtx}
}

func (l *GetChatLogLogic) GetChatLog(req *types.ChatLogReq) (*types.ChatLogResp, error) {
	uid := ctxdata.GetUId(l.ctx)
	if uid == "" {
		return nil, xerr.NewUnauthorizedErr("用户未登录或身份凭证无效")
	}
	if err := l.authorizeConversation(uid, req.ConversationId); err != nil {
		return nil, err
	}
	data, err := l.svcCtx.Im.GetChatLog(l.ctx, &imclient.GetChatLogReq{
		ConversationId: req.ConversationId, BeforeSeq: req.BeforeSeq, Limit: req.Limit,
	})
	if err != nil {
		return nil, err
	}
	var response types.ChatLogResp
	if err := copier.Copy(&response, data); err != nil {
		return nil, err
	}
	return &response, nil
}

func (l *GetChatLogLogic) authorizeConversation(uid, conversationID string) error {
	if strings.Contains(conversationID, "_") {
		parts := strings.SplitN(conversationID, "_", 3)
		if len(parts) != 2 || (parts[0] != uid && parts[1] != uid) {
			return xerr.NewForbiddenErr("会话不存在或无权访问")
		}
		return nil
	}
	membership, err := l.svcCtx.Social.CheckGroupMember(l.ctx, &socialclient.CheckGroupMemberReq{
		GroupId: conversationID, UserId: uid,
	})
	if err != nil || !membership.GetIsMember() {
		return xerr.NewForbiddenErr("会话不存在或无权访问")
	}
	return nil
}
