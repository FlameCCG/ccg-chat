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
	// ErrUserPwdError 同时覆盖"手机号未注册"与"密码错误"两种情况：
	// 区分二者会向攻击者提供手机号枚举能力。
	ErrUserPwdError   = xerr.New(xerr.UnauthorizedError, "手机号或密码错误")
	ErrRecordNotFound = xerr.New(xerr.NotFoundError, "记录不存在")

	// dummyPasswordHash 用于时序对齐：手机号不存在时也执行一次同等成本的
	// bcrypt 比较，抹平"未注册快速失败"与"密码错误慢速失败"的响应时间差，
	// 防止通过耗时枚举已注册手机号。进程启动时生成一次。
	dummyPasswordHash, _ = encrypt.GenPasswordHash([]byte("easy-chat-login-timing-equalizer"))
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
			// 不暴露"手机号未注册"；同时做一次假哈希比较对齐时序，
			// 与密码错误路径返回同一错误且耗时相当
			encrypt.ValidatePasswordHash(in.Password, string(dummyPasswordHash))
			return nil, pkgErr.WithStack(ErrUserPwdError)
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
