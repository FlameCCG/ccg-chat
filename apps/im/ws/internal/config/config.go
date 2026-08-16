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
	// Tls 同时配置 CertFile 与 KeyFile 时以 wss 提供服务，留空则使用明文 ws。
	Tls struct {
		CertFile string `json:",optional"`
		KeyFile  string `json:",optional"`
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
