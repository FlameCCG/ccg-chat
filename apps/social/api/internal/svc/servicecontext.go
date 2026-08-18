package svc

import (
	"time"

	"easy-chat/ccg-chat/apps/im/rpc/imclient"
	"easy-chat/ccg-chat/apps/social/api/internal/config"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/apps/user/rpc/userclient"
	"easy-chat/ccg-chat/pkg/interceptor"
	"easy-chat/ccg-chat/pkg/middleware"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/zrpc"
)

type ServiceContext struct {
	Config                config.Config
	IdempotencyMiddleware rest.Middleware
	LimitMiddleware       rest.Middleware
	*redis.Redis
	socialclient.Social
	userclient.User
	imclient.Im
}

func NewServiceContext(c config.Config) *ServiceContext {
	rate := c.RateLimit.Rate
	if rate <= 0 {
		rate = 100
	}
	burst := c.RateLimit.Burst
	if burst <= 0 {
		burst = 500
	}

	rds := redis.MustNewRedis(c.Redisx)
	idempotencyStore, err := interceptor.NewRedisIdempotencyStore(
		rds,
		time.Duration(c.Idempotency.LeaseSeconds)*time.Second,
		time.Duration(c.Idempotency.ResultSeconds)*time.Second,
	)
	logx.Must(err)
	idempotencyMiddleware, err := middleware.NewIdempotencyMiddleware(
		idempotencyStore,
		middleware.IdempotencyConfig{
			MaxKeyBytes:  c.Idempotency.MaxKeyBytes,
			MaxBodyBytes: c.Idempotency.MaxBodyBytes,
		},
	)
	logx.Must(err)

	return &ServiceContext{
		Config:                c,
		Social:                socialclient.NewSocial(zrpc.MustNewClient(c.SocialRpc)),
		User:                  userclient.NewUser(zrpc.MustNewClient(c.UserRpc)),
		Im:                    imclient.NewIm(zrpc.MustNewClient(c.ImRpc)),
		Redis:                 rds,
		IdempotencyMiddleware: idempotencyMiddleware.Handler,
		LimitMiddleware:       middleware.NewLimitMiddleware(c.Redisx).TokenLimitHandler(rate, burst),
	}
}
