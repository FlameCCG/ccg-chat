package logic

import (
	"context"
	"easy-chat/ccg-chat/apps/user/models"
	"easy-chat/ccg-chat/apps/user/rpc/internal/svc"
	"easy-chat/ccg-chat/apps/user/rpc/user"
	"easy-chat/ccg-chat/pkg/ctxdata"
	"easy-chat/ccg-chat/pkg/encrypt"
	"easy-chat/ccg-chat/pkg/xerr"
	"errors"
	pkgErr "github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/logx"
	"time"
)

var (
	ErrPhoneNotRegister = xerr.New(xerr.ServerCommonError, "手机号未注册")
	ErrUserPwdError     = xerr.New(xerr.ServerCommonError, "用户名或密码错误")
	ErrRecordNotFound   = xerr.New(xerr.ServerCommonError, "记录不存在")
)

type LoginLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewLoginLogic(ctx context.Context, svcCtx *svc.ServiceContext) *LoginLogic {
	return &LoginLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *LoginLogic) Login(in *user.LoginReq) (*user.LoginResp, error) {
	// 验证用户是否注册，根据手机号码验证
	userEntity, err := l.svcCtx.UsersModel.FindByPhone(l.ctx, in.Phone)
	if err != nil {
		if errors.Is(err, models.ErrNotFound) {
			return nil, pkgErr.WithStack(ErrPhoneNotRegister)
		}
		return nil, pkgErr.Wrapf(xerr.NewDBErr(), "find user by phone error %v,req %v", err, in.Phone)
	}

	// 密码验证
	if !encrypt.ValidatePasswordHash(in.Password, userEntity.Password.String) {
		return nil, pkgErr.WithStack(ErrUserPwdError)
	}

	// 生成token
	now := time.Now().Unix()
	token, err := ctxdata.GetJwtToken(l.svcCtx.Config.Jwt.AccessSecret,
		now, l.svcCtx.Config.Jwt.AccessExpire, userEntity.Id)
	if err != nil {
		return nil, pkgErr.Wrapf(xerr.NewInternalErr(), "generate token error %v", err)
	}
	// 返回token
	return &user.LoginResp{
		Id:     userEntity.Id,
		Token:  token,
		Expire: now + l.svcCtx.Config.Jwt.AccessExpire,
	}, nil
}
