package group

import (
	"context"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/pkg/online"

	"easy-chat/ccg-chat/apps/social/api/internal/svc"
	"easy-chat/ccg-chat/apps/social/api/internal/types"

	"github.com/zeromicro/go-zero/core/logx"
)

type GroupUsersOnlineLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

// 群成员在线状态
func NewGroupUsersOnlineLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GroupUsersOnlineLogic {
	return &GroupUsersOnlineLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *GroupUsersOnlineLogic) GroupUsersOnline(req *types.GroupUsersOnlineReq) (resp *types.GroupUsersOnlineResp, err error) {
	groupUsers, err := l.svcCtx.Social.GroupUsers(l.ctx, &socialclient.GroupUsersReq{GroupId: req.GroupId})
	if err != nil || len(groupUsers.List) == 0 {
		return &types.GroupUsersOnlineResp{}, err
	}

	// 缓存中查询 online 状态
	uids := make([]string, 0, len(groupUsers.List))
	for _, groupUser := range groupUsers.List {
		uids = append(uids, groupUser.UserId)
	}
	// 批量查询指定成员的在线键，不触碰其他用户的数据。
	resOnlineList, err := online.OnlineMap(l.ctx, l.svcCtx.Redis, uids)
	if err != nil {
		return nil, err
	}
	return &types.GroupUsersOnlineResp{OnlineList: resOnlineList}, nil
}
