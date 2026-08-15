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
}
