package config

import (
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/zrpc"
)

type Config struct {
	service.ServiceConf
	ListenOn string
	NodeID   string
	JwtAuth  struct {
		AccessSecret string
	}
	// Tls 同时配置 CertFile 与 KeyFile 时以 wss 提供服务，留空则使用明文 ws。
	Tls struct {
		CertFile string `json:",optional"`
		KeyFile  string `json:",optional"`
	} `json:",optional"`
	SocialRpc zrpc.RpcClientConf
	Redisx    redis.RedisConf
	Kafka     struct {
		Brokers              []string
		ChatCommandTopic     string
		ReadCommandTopic     string
		DeliveryTopic        string
		MembershipTopic      string
		DeliveryDeadLetter   string
		MembershipDeadLetter string
	}
}
