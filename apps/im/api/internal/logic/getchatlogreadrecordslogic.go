package logic

import (
	"context"

	"ccg-chat/apps/im/api/internal/svc"
	"ccg-chat/apps/im/api/internal/types"
	"ccg-chat/apps/social/rpc/socialclient"
	"ccg-chat/apps/user/rpc/user"
	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/ctxdata"
	"ccg-chat/pkg/xerr"
	"github.com/zeromicro/go-zero/core/logx"
)

type GetChatLogReadRecordsLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewGetChatLogReadRecordsLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GetChatLogReadRecordsLogic {
	return &GetChatLogReadRecordsLogic{Logger: logx.WithContext(ctx), ctx: ctx, svcCtx: svcCtx}
}

func (l *GetChatLogReadRecordsLogic) GetChatLogReadRecords(req *types.GetChatLogReadRecordsReq) (*types.GetChatLogReadRecordsResp, error) {
	uid := ctxdata.GetUId(l.ctx)
	if uid == "" || req.MsgId == "" {
		return nil, xerr.NewUnauthorizedErr("用户未登录或身份凭证无效")
	}
	details, err := l.svcCtx.CachedReadDetails(l.ctx, req.MsgId)
	if err != nil || details.GetMessage() == nil {
		return nil, xerr.NewForbiddenErr("消息不存在或无权访问")
	}
	message := details.GetMessage()
	switch constants.ChatType(message.GetChatType()) {
	case constants.SingleChatType:
		if uid != message.GetSendId() && uid != message.GetRecvId() {
			return nil, xerr.NewForbiddenErr("消息不存在或无权访问")
		}
	case constants.GroupChatType:
		membership, memberErr := l.svcCtx.Social.CheckGroupMember(l.ctx, &socialclient.CheckGroupMemberReq{
			GroupId: message.GetConversationId(), UserId: uid,
		})
		if memberErr != nil || !membership.GetIsMember() {
			return nil, xerr.NewForbiddenErr("消息不存在或无权访问")
		}
	default:
		return nil, xerr.NewForbiddenErr("消息不存在或无权访问")
	}
	response := &types.GetChatLogReadRecordsResp{
		ReadCount: int32(details.GetReadCount()), UnReadCount: int32(details.GetUnreadCount()),
		DetailAvailable: details.GetDetailAvailable(),
	}
	if !details.GetDetailAvailable() {
		return response, nil
	}
	ids := append(append([]string(nil), details.GetReadUserIds()...), details.GetUnreadUserIds()...)
	users, err := l.svcCtx.User.FindUser(l.ctx, &user.FindUserReq{Ids: ids})
	if err != nil {
		return nil, err
	}
	userByID := make(map[string]*user.UserEntity, len(users.User))
	for _, entity := range users.User {
		userByID[entity.Id] = entity
	}
	response.Reads = memberInfos(details.GetReadUserIds(), userByID)
	response.UnReads = memberInfos(details.GetUnreadUserIds(), userByID)
	return response, nil
}

func memberInfos(ids []string, users map[string]*user.UserEntity) []*types.ChatLogMemberInfo {
	result := make([]*types.ChatLogMemberInfo, 0, len(ids))
	for _, id := range ids {
		info := &types.ChatLogMemberInfo{UserId: id}
		if entity := users[id]; entity != nil {
			info.Nickname, info.Avatar = entity.Nickname, entity.Avatar
		}
		result = append(result, info)
	}
	return result
}
