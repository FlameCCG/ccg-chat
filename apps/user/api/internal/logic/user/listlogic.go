package user

import (
	"context"
	"easy-chat/ccg-chat/apps/user/api/internal/svc"
	"easy-chat/ccg-chat/apps/user/api/internal/types"
	"easy-chat/ccg-chat/apps/user/rpc/userclient"
	"github.com/jinzhu/copier"
	"github.com/zeromicro/go-zero/core/logx"
)

type ListLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

// 用户列表
func NewListLogic(ctx context.Context, svcCtx *svc.ServiceContext) *ListLogic {
	return &ListLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *ListLogic) List(req *types.UserListReq) (resp *types.UserListResponse, err error) {
	list, err := l.svcCtx.User.UserList(l.ctx, &userclient.PageInfo{
		Page: req.PageNum,
		Size: req.PageSize,
	})
	if err != nil {
		return nil, err
	}
	resp = &types.UserListResponse{
		Total: int32(len(list.User)),
	}
	for _, user := range list.User {
		var res types.UserInfoResp
		_ = copier.Copy(&res.Info, &user)
		resp.List = append(resp.List, res)
	}
	return
}
