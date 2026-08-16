package user

import (
	"context"
	"time"

	"easy-chat/ccg-chat/apps/user/rpc/user"
	"easy-chat/ccg-chat/pkg/online"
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

	// Online status is written to a per-user key with a TTL and refreshed by
	// WS activity. A failed write must not leave a user silently offline
	// forever. The key value is an activity timestamp, never the JWT token
	// itself.
	if err = online.Mark(l.ctx, l.svcCtx.Redis, loginResp.Id, time.Now()); err != nil {
		return nil, pkgErr.Wrapf(xerr.NewDBErr(), "set online status error: %v", err)
	}
	return
}
