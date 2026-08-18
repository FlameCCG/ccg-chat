package config

import (
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/zrpc"
)

type Config struct {
	rest.RestConf
	Redisx    redis.RedisConf
	SocialRpc zrpc.RpcClientConf
	UserRpc   zrpc.RpcClientConf
	ImRpc     zrpc.RpcClientConf
	JwtAuth   struct {
		AccessSecret string
		//AccessExpire int64
	}
	RateLimit struct {
		Rate  int `json:",default=100"`
		Burst int `json:",default=500"`
	}
	Idempotency struct {
		LeaseSeconds  int   `json:",default=300"`
		ResultSeconds int   `json:",default=3600"`
		MaxKeyBytes   int   `json:",default=128"`
		MaxBodyBytes  int64 `json:",default=1048576"`
	}
}
