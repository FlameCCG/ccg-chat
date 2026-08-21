package config

import (
	"github.com/zeromicro/go-zero/core/stores/cache"
	"github.com/zeromicro/go-zero/zrpc"
)

type Config struct {
	zrpc.RpcServerConf
	ConcurrencyLimit int `json:",default=100"`
	Mysql            struct {
		DataSource string
	}
	Cache cache.CacheConf
	Jwt   struct {
		AccessSecret string
		AccessExpire int64
	}
	MembershipKafka struct {
		Brokers []string
		Topic   string
	}
}
