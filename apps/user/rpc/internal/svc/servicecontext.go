package svc

import (
	"easy-chat/ccg-chat/apps/user/models"
	"easy-chat/ccg-chat/apps/user/rpc/internal/config"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/ctxdata"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
	"time"
)

type ServiceContext struct {
	Config config.Config
	models.UsersModel
	*redis.Redis
}

func NewServiceContext(c config.Config) *ServiceContext {
	sqlConn := sqlx.NewMysql(c.Mysql.DataSource)
	return &ServiceContext{
		Config:     c,
		UsersModel: models.NewUsersModel(sqlConn, c.Cache),
		Redis:      redis.MustNewRedis(c.Redisx),
	}
}

func (svc *ServiceContext) SetRootToken() error {
	// 生成jwt
	systemToken, err := ctxdata.GetJwtToken(svc.Config.Jwt.AccessSecret, time.Now().Unix(),
		99999, constants.SYSTEM_ROOT_UID)
	if err != nil {
		return err
	}
	return svc.Redis.Set(constants.REDIS_SYSTEM_ROOT_TOKEN, systemToken)
}
