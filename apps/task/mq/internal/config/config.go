/**
 * @author: dn-jinmin/dn-jinmin
 * @doc:
 */

package config

import (
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/zrpc"
)

type Config struct {
	service.ServiceConf
	ListenOn  string
	SocialRpc zrpc.RpcClientConf
	Mongo     struct {
		Url string
		Db  string
	}
	Kafka struct {
		Brokers           []string
		ChatCommandTopic  string
		ReadCommandTopic  string
		DeliveryTopic     string
		ChatDeadLetter    string
		ReadDeadLetter    string
		ChatConsumerGroup string
		ReadConsumerGroup string
	}
}
