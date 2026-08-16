package logic

import (
	"context"
	"database/sql"
	"easy-chat/ccg-chat/apps/user/models"
	"easy-chat/ccg-chat/pkg/ctxdata"
	"easy-chat/ccg-chat/pkg/encrypt"
	"easy-chat/ccg-chat/pkg/wuid"
	"easy-chat/ccg-chat/pkg/xerr"
	"errors"
	"github.com/go-sql-driver/mysql"
	pkgErr "github.com/pkg/errors"
	"time"

	"easy-chat/ccg-chat/apps/user/rpc/internal/svc"
	"easy-chat/ccg-chat/apps/user/rpc/user"

	"github.com/zeromicro/go-zero/core/logx"
)

// mysqlErrDuplicateEntry 是 MySQL 的唯一键冲突错误号（Error 1062）。
const mysqlErrDuplicateEntry = 1062

var (
	ErrPhoneIsRegistered = xerr.NewConflictErr("手机号码已注册")
)

type RegisterLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewRegisterLogic(ctx context.Context, svcCtx *svc.ServiceContext) *RegisterLogic {
	return &RegisterLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *RegisterLogic) Register(in *user.RegisterReq) (*user.RegisterResp, error) {
	// 验证用户是否注册，根据手机号码验证
	userEntity, err := l.svcCtx.UsersModel.FindByPhone(l.ctx, in.Phone)

	if err != nil && !errors.Is(err, models.ErrNotFound) {
		return nil, err
	}

	if userEntity != nil {
		return nil, ErrPhoneIsRegistered
	}

	userId, err := wuid.GenUid(l.svcCtx.Config.Mysql.DataSource)
	if err != nil {
		return nil, pkgErr.Wrapf(xerr.NewInternalErr(), "generate user id error: %v", err)
	}
	// 定义用户数据
	userEntity = &models.Users{
		Id:       userId,
		Avatar:   in.Avatar,
		Nickname: in.Nickname,
		Phone:    in.Phone,
		Sex: sql.NullInt64{
			Int64: int64(in.Sex),
			Valid: true,
		},
	}

	// 加密密码
	if len(in.Password) > 0 {
		passwordHash, err := encrypt.GenPasswordHash([]byte(in.Password))
		if err != nil {
			return nil, pkgErr.Wrapf(xerr.NewInternalErr(), "生成密码hash失败: %v", err)
		}
		userEntity.Password = sql.NullString{
			String: string(passwordHash),
			Valid:  true,
		}
	}

	// 保存用户数据
	_, err = l.svcCtx.UsersModel.Insert(l.ctx, userEntity)
	if err != nil {
		// 并发注册同一手机号时命中唯一键 uk_phone（Error 1062）
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == mysqlErrDuplicateEntry {
			return nil, ErrPhoneIsRegistered
		}
		return nil, err
	}

	// 生成token
	now := time.Now().Unix()
	token, err := ctxdata.GetJwtToken(l.svcCtx.Config.Jwt.AccessSecret,
		now, l.svcCtx.Config.Jwt.AccessExpire, userEntity.Id)
	if err != nil {
		return nil, err
	}

	// 返回token
	return &user.RegisterResp{
		Token:  token,
		Expire: now + l.svcCtx.Config.Jwt.AccessExpire,
	}, nil
}
