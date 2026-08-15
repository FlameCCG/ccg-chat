package group

import (
	"context"
	"errors"

	"easy-chat/ccg-chat/apps/social/api/internal/svc"
	"easy-chat/ccg-chat/apps/social/api/internal/types"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/ctxdata"

	"github.com/jinzhu/copier"
	"github.com/zeromicro/go-zero/core/logx"
)

type GroupPutInListLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewGroupPutInListLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GroupPutInListLogic {
	return &GroupPutInListLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *GroupPutInListLogic) GroupPutInList(req *types.GroupPutInListReq) (resp *types.GroupPutInListResp, err error) {
	uid := ctxdata.GetUId(l.ctx)

	// 校验当前用户是否为该群群主或管理员
	groupUsers, err := l.svcCtx.Social.GroupUsers(l.ctx, &socialclient.GroupUsersReq{
		GroupId: req.GroupId,
	})
	if err != nil {
		return nil, err
	}

	var isAdmin bool
	for _, member := range groupUsers.List {
		if member.UserId == uid && (constants.GroupRoleLevel(member.RoleLevel) == constants.CreatorGroupRoleLevel ||
			constants.GroupRoleLevel(member.RoleLevel) == constants.ManagerGroupRoleLevel) {
			isAdmin = true
			break
		}
	}
	if !isAdmin {
		return nil, errors.New("无权查看该群入群申请列表")
	}

	list, err := l.svcCtx.Social.GroupPutinList(l.ctx, &socialclient.GroupPutinListReq{
		GroupId: req.GroupId,
	})
	if err != nil || list == nil {
		return nil, err
	}

	var respList []*types.GroupRequests
	_ = copier.Copy(&respList, list.List)
	return &types.GroupPutInListResp{List: respList}, nil
}
