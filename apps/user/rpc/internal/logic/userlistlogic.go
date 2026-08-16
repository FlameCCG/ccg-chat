package logic

import (
	"context"
	"easy-chat/ccg-chat/apps/user/models"

	"github.com/jinzhu/copier"
	"github.com/pkg/errors"

	"easy-chat/ccg-chat/apps/user/rpc/internal/svc"
	"easy-chat/ccg-chat/apps/user/rpc/user"

	"github.com/zeromicro/go-zero/core/logx"
)

type UserListLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewUserListLogic(ctx context.Context, svcCtx *svc.ServiceContext) *UserListLogic {
	return &UserListLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *UserListLogic) UserList(in *user.PageInfo) (*user.FindUserResp, error) {
	users, err := l.svcCtx.UsersModel.ListPage(l.ctx, in.Page, in.Size)
	if err != nil && !errors.Is(err, models.ErrNotFound) {
		return nil, err
	}
	res := user.FindUserResp{}
	_ = copier.Copy(&res.User, users)
	return &res, nil
}
