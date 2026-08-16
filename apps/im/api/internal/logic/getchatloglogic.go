package logic

import (
	"context"
	"strings"

	"easy-chat/ccg-chat/apps/im/api/internal/svc"
	"easy-chat/ccg-chat/apps/im/api/internal/types"
	"easy-chat/ccg-chat/apps/im/rpc/imclient"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/pkg/ctxdata"
	"easy-chat/ccg-chat/pkg/xerr"

	"github.com/jinzhu/copier"
	"github.com/zeromicro/go-zero/core/logx"
)

type GetChatLogLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

// 根据用户获取聊天记录
func NewGetChatLogLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GetChatLogLogic {
	return &GetChatLogLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *GetChatLogLogic) GetChatLog(req *types.ChatLogReq) (resp *types.ChatLogResp, err error) {
	uid := ctxdata.GetUId(l.ctx)
	if uid == "" {
		return nil, xerr.NewUnauthorizedErr("用户未登录或身份凭证无效")
	}

	// 校验会话权限
	if strings.Contains(req.ConversationId, "_") {
		// 单聊会话格式为 id1_id2
		parts := strings.Split(req.ConversationId, "_")
		if len(parts) != 2 || (parts[0] != uid && parts[1] != uid) {
			return nil, xerr.NewForbiddenErr("会话不存在或无权访问")
		}
	} else {
		// 群聊会话，校验用户是否属于该群
		groupUsers, err := l.svcCtx.Social.GroupUsers(l.ctx, &socialclient.GroupUsersReq{
			GroupId: req.ConversationId,
		})
		if err != nil {
			return nil, xerr.NewForbiddenErr("会话不存在或无权访问")
		}
		var isMember bool
		for _, member := range groupUsers.List {
			if member.UserId == uid {
				isMember = true
				break
			}
		}
		if !isMember {
			return nil, xerr.NewForbiddenErr("会话不存在或无权访问")
		}
	}

	data, err := l.svcCtx.GetChatLog(l.ctx, &imclient.GetChatLogReq{
		ConversationId: req.ConversationId,
		StartSendTime:  req.StartSendTime,
		EndSendTime:    req.EndSendTime,
		Count:          req.Count,
	})
	if err != nil {
		return nil, err
	}
	var res types.ChatLogResp
	_ = copier.Copy(&res, data)
	return &res, nil
}
