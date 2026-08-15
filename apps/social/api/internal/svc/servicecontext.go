package svc

import (
	"easy-chat/ccg-chat/apps/im/rpc/imclient"
	"easy-chat/ccg-chat/apps/social/api/internal/config"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/apps/user/rpc/userclient"
	"easy-chat/ccg-chat/pkg/interceptor"
	"easy-chat/ccg-chat/pkg/interceptor/rpcclient"
	"easy-chat/ccg-chat/pkg/middleware"
	"time"

	"github.com/zeromicro/go-zero/core/load"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
)

var retryPolicy = `{
	"methodConfig" : [{
	"name": [{
		"service": "social.social"
	}],
	"waitForReady": true,
	"retryPolicy": {
		"maxAttempts": 5,
		"initialBackoff": "0.001s",
		"maxBackoff": "0.002s",
		"backoffMultiplier": 1.0,
		"retryableStatusCodes": ["UNKNOWN"]   
	}
  }]
}`

type ServiceContext struct {
	Config                config.Config
	IdempotenceMiddleware rest.Middleware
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

	return &ServiceContext{
		Config: c,
		Social: socialclient.NewSocial(
			zrpc.MustNewClient(
				c.SocialRpc,
				zrpc.WithDialOption(grpc.WithDefaultServiceConfig(retryPolicy)),      // 重试策略配置
				zrpc.WithUnaryClientInterceptor(interceptor.DefaultIdempotentClient), // 调用rpc方法前的幂等拦截器
			)),
		User: userclient.NewUser(
			zrpc.MustNewClient(
				c.UserRpc,
				zrpc.WithUnaryClientInterceptor(
					rpcclient.NewSheddingClient(
						"user-rpc",
						load.WithBuckets(10),
						load.WithCpuThreshold(900), // 900 = 90% CPU 阈值
						load.WithWindow(time.Second*5),
					),
				),
			),
		),
		Im:                    imclient.NewIm(zrpc.MustNewClient(c.ImRpc)),
		Redis:                 redis.MustNewRedis(c.Redisx),
		IdempotenceMiddleware: middleware.NewIdempotenceMiddleware().Handler, // 幂等中间件
		LimitMiddleware:       middleware.NewLimitMiddleware(c.Redisx).TokenLimitHandler(rate, burst),
	}
}
