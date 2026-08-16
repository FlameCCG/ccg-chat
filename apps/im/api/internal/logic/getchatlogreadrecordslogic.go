package logic

import (
	"context"

	"easy-chat/ccg-chat/apps/im/api/internal/svc"
	"easy-chat/ccg-chat/apps/im/api/internal/types"
	"easy-chat/ccg-chat/apps/im/rpc/im"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/apps/user/rpc/user"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/ctxdata"
	"easy-chat/ccg-chat/pkg/xerr"

	"github.com/zeromicro/go-zero/core/logx"
)

type GetChatLogReadRecordsLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewGetChatLogReadRecordsLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GetChatLogReadRecordsLogic {
	return &GetChatLogReadRecordsLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *GetChatLogReadRecordsLogic) GetChatLogReadRecords(req *types.GetChatLogReadRecordsReq) (resp *types.GetChatLogReadRecordsResp, err error) {
	uid := ctxdata.GetUId(l.ctx)
	if uid == "" {
		return nil, xerr.NewUnauthorizedErr("用户未登录或身份凭证无效")
	}

	chatlogs, err := l.svcCtx.Im.GetChatLog(l.ctx, &im.GetChatLogReq{
		MsgId: req.MsgId,
	})
	if err != nil || len(chatlogs.List) == 0 {
		return nil, xerr.NewForbiddenErr("消息不存在或无权访问")
	}
	var (
		chatlog = chatlogs.List[0]
		reads   = []string{chatlog.SendId}
		unreads []string
		ids     []string
	)

	// 校验当前用户是否有权访问该消息的已读记录
	readUserSet := make(map[string]struct{}, len(chatlog.ReadUsers))
	for _, u := range chatlog.ReadUsers {
		readUserSet[u] = struct{}{}
	}

	switch constants.ChatType(chatlog.ChatType) {
	case constants.SingleChatType:
		if uid != chatlog.SendId && uid != chatlog.RecvId {
			return nil, xerr.NewForbiddenErr("消息不存在或无权访问")
		}
		if _, ok := readUserSet[chatlog.RecvId]; ok {
			reads = append(reads, chatlog.RecvId)
		} else {
			unreads = []string{chatlog.RecvId}
		}
		ids = []string{chatlog.RecvId, chatlog.SendId}
	case constants.GroupChatType:
		groupUsers, err := l.svcCtx.Social.GroupUsers(l.ctx,
			&socialclient.GroupUsersReq{
				GroupId: chatlog.RecvId,
			},
		)
		if err != nil {
			return nil, xerr.NewForbiddenErr("消息不存在或无权访问")
		}
		var isMember bool
		for _, member := range groupUsers.List {
			if member.UserId == uid {
				isMember = true
				break
			}
		}
		if !isMember {
			return nil, xerr.NewForbiddenErr("消息不存在或无权访问")
		}
		for _, member := range groupUsers.List {
			ids = append(ids, member.UserId)

			if member.UserId == chatlog.SendId {
				continue
			}

			if _, ok := readUserSet[member.UserId]; ok {
				reads = append(reads, member.UserId)
			} else {
				unreads = append(unreads, member.UserId)
			}
		}
	}
	userEntity, err := l.svcCtx.User.FindUser(l.ctx, &user.FindUserReq{
		Ids: ids,
	})
	if err != nil {
		return nil, err
	}

	userEntitySet := make(map[string]*user.UserEntity, len(userEntity.User))
	for i, entity := range userEntity.User {
		userEntitySet[entity.Id] = userEntity.User[i]
	}
	readMembers := make([]*types.ChatLogMemberInfo, 0, len(reads))
	for _, readId := range reads {
		info := &types.ChatLogMemberInfo{UserId: readId}
		if u := userEntitySet[readId]; u != nil {
			info.Nickname = u.Nickname
			info.Avatar = u.Avatar
		}
		readMembers = append(readMembers, info)
	}

	unReadMembers := make([]*types.ChatLogMemberInfo, 0, len(unreads))
	for _, unreadId := range unreads {
		info := &types.ChatLogMemberInfo{UserId: unreadId}
		if u := userEntitySet[unreadId]; u != nil {
			info.Nickname = u.Nickname
			info.Avatar = u.Avatar
		}
		unReadMembers = append(unReadMembers, info)
	}

	return &types.GetChatLogReadRecordsResp{
		ReadCount:   int32(len(readMembers)),
		UnReadCount: int32(len(unReadMembers)),
		Reads:       readMembers,
		UnReads:     unReadMembers,
	}, nil
}
