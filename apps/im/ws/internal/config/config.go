package config

import (
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/zrpc"
)

type Config struct {
	service.ServiceConf
	ListenOn string
	JwtAuth  struct {
		AccessSecret string
	}
	Mongo struct {
		Url string
		Db  string
	}
	MsgChatTransfer struct {
		Topic       string
		Addrs       []string
		PushTimeout int64 `json:",default=5"`
	}
	MsgReadTransfer struct {
		Topic       string
		Addrs       []string
		PushTimeout int64 `json:",default=5"`
	}
	SocialRpc zrpc.RpcClientConf
	Redisx    redis.RedisConf
}
