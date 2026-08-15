package group

import (
	"context"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/pkg/constants"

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
	onlines, err := l.svcCtx.Redis.Hgetall(constants.REDIS_ONLINE_USER)
	if err != nil {
		return nil, err
	}
	resOnlineList := make(map[string]bool, len(uids))
	for _, u := range uids {
		if _, ok := onlines[u]; ok {
			resOnlineList[u] = true
			continue
		}
		resOnlineList[u] = false
	}
	return &types.GroupUsersOnlineResp{OnlineList: resOnlineList}, nil
}
