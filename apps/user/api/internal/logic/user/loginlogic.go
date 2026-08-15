package user

import (
	"context"

	"easy-chat/ccg-chat/apps/user/rpc/user"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/xerr"
	"github.com/jinzhu/copier"
	pkgErr "github.com/pkg/errors"

	"easy-chat/ccg-chat/apps/user/api/internal/svc"
	"easy-chat/ccg-chat/apps/user/api/internal/types"

	"github.com/zeromicro/go-zero/core/logx"
)

type LoginLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

// 用户登入
func NewLoginLogic(ctx context.Context, svcCtx *svc.ServiceContext) *LoginLogic {
	return &LoginLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *LoginLogic) Login(req *types.LoginReq) (resp *types.LoginResp, err error) {
	loginResp, err := l.svcCtx.User.Login(l.ctx, &user.LoginReq{
		Phone:    req.Phone,
		Password: req.Password,
	})
	if err != nil {
		return nil, err
	}
	resp = new(types.LoginResp)
	_ = copier.Copy(resp, loginResp)

	// Online status is written with a TTL and refreshed by WS activity. A
	// failed write must not leave a user silently offline forever.
	if err = l.svcCtx.Redis.HsetCtx(l.ctx, constants.REDIS_ONLINE_USER, loginResp.Id, loginResp.Token); err != nil {
		return nil, pkgErr.Wrapf(xerr.NewDBErr(), "set online status error: %v", err)
	}
	if err = l.svcCtx.Redis.ExpireCtx(l.ctx, constants.REDIS_ONLINE_USER, constants.REDIS_ONLINE_USER_TTL_SECONDS); err != nil {
		_, _ = l.svcCtx.Redis.HdelCtx(l.ctx, constants.REDIS_ONLINE_USER, loginResp.Id)
		return nil, pkgErr.Wrapf(xerr.NewDBErr(), "set online status ttl error: %v", err)
	}
	return
}
