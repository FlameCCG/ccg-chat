package svc

import (
	"time"

	"easy-chat/ccg-chat/apps/im/immodels"
	"easy-chat/ccg-chat/apps/im/ws/internal/config"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/apps/task/mq/mqclient"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/zrpc"
)

type ServiceContext struct {
	Config config.Config
	immodels.ChatLogModel
	mqclient.MsgChatTransferClient
	mqclient.MsgReadTransferClient
	socialclient.Social
	*redis.Redis
}

func NewServiceContext(cfg config.Config) *ServiceContext {
	chatTimeout := time.Duration(cfg.MsgChatTransfer.PushTimeout) * time.Second
	if chatTimeout <= 0 {
		chatTimeout = 5 * time.Second
	}
	readTimeout := time.Duration(cfg.MsgReadTransfer.PushTimeout) * time.Second
	if readTimeout <= 0 {
		readTimeout = 5 * time.Second
	}

	return &ServiceContext{
		Config:                cfg,
		MsgChatTransferClient: mqclient.NewMsgChatTransferClient(cfg.MsgChatTransfer.Addrs, cfg.MsgChatTransfer.Topic, mqclient.WithPushTimeout(chatTimeout)),
		MsgReadTransferClient: mqclient.NewMsgReadTransferClient(cfg.MsgReadTransfer.Addrs, cfg.MsgReadTransfer.Topic, mqclient.WithPushTimeout(readTimeout)),
		ChatLogModel:          immodels.MustChatLogModel(cfg.Mongo.Url, cfg.Mongo.Db),
		Social:                socialclient.NewSocial(zrpc.MustNewClient(cfg.SocialRpc)),
		Redis:                 redis.MustNewRedis(cfg.Redisx),
	}
}
