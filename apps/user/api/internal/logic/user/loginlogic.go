package user

import (
	"context"
	"easy-chat/ccg-chat/apps/user/rpc/user"
	"easy-chat/ccg-chat/pkg/constants"
	"fmt"
	"github.com/jinzhu/copier"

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
	fmt.Println(l.svcCtx.Config.Database)
	loginResp, err := l.svcCtx.User.Login(l.ctx, &user.LoginReq{
		Phone:    req.Phone,
		Password: req.Password,
	})
	if err != nil {
		return nil, err
	}
	resp = new(types.LoginResp)
	_ = copier.Copy(resp, loginResp)
	l.svcCtx.Redis.HsetCtx(l.ctx, constants.REDIS_ONLINE_USER, loginResp.Id, loginResp.Token)
	return
}
