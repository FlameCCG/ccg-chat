/**
 * @author: dn-jinmin/dn-jinmin
 * @doc:
 */

package config

import (
	"github.com/zeromicro/go-queue/kq"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/zrpc"
)

type Config struct {
	service.ServiceConf
	ListenOn        string
	MsgChatTransfer kq.KqConf
	MsgReadTransfer kq.KqConf
	SocialRpc       zrpc.RpcClientConf
	Redisx          redis.RedisConf
	MsgReadHandler  struct {
		GroupMsgReadHandler          int
		GroupMsgReadRecordsDelayTime int
		GroupMsgReadRecordsMaxCount  int
	}
	Mongo struct {
		Url string
		Db  string
	}
	Ws struct {
		Host string
	}
}
