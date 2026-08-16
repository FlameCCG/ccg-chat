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
	// DeadLetter 死信 topic：永久性错误（畸形 JSON、校验/越权失败）的
	// 原始消息转投至此，供审计与重放；Topic 留空表示禁用（仅记日志）。
	DeadLetter struct {
		ChatTopic string `json:",optional"`
		ReadTopic string `json:",optional"`
	}
	MsgReadHandler struct {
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
