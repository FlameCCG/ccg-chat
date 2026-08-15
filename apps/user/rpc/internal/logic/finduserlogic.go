package logic

import (
	"context"
	"easy-chat/ccg-chat/apps/user/models"
	"easy-chat/ccg-chat/apps/user/rpc/internal/svc"
	"easy-chat/ccg-chat/apps/user/rpc/user"
	"errors"
	"github.com/jinzhu/copier"
	pkgErr "github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/logx"
)

type FindUserLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewFindUserLogic(ctx context.Context, svcCtx *svc.ServiceContext) *FindUserLogic {
	return &FindUserLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *FindUserLogic) FindUser(in *user.FindUserReq) (*user.FindUserResp, error) {
	var (
		userEntities []*models.Users
		err          error
	)

	if in.Phone != "" {
		var userEntity *models.Users
		userEntity, err = l.svcCtx.UsersModel.FindByPhone(l.ctx, in.Phone)
		if err == nil && userEntity != nil {
			userEntities = append(userEntities, userEntity)
		}
	} else if in.Name != "" {
		userEntities, err = l.svcCtx.UsersModel.ListByName(l.ctx, in.Name)
	} else if len(in.Ids) > 0 {
		userEntities, err = l.svcCtx.UsersModel.ListByIds(l.ctx, in.Ids)
	}
	if err != nil {
		if errors.Is(err, models.ErrNotFound) {
			return nil, pkgErr.WithStack(ErrRecordNotFound)
		} else {
			return nil, pkgErr.WithStack(err)
		}
	}

	var userResp []*user.UserEntity
	_ = copier.Copy(&userResp, userEntities)

	return &user.FindUserResp{
		User: userResp,
	}, nil
}
