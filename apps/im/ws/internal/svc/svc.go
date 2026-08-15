package svc

import (
	"easy-chat/ccg-chat/apps/im/immodels"
	"easy-chat/ccg-chat/apps/im/ws/internal/config"
	"easy-chat/ccg-chat/apps/task/mq/mqclient"
)

type ServiceContext struct {
	Config config.Config
	immodels.ChatLogModel
	mqclient.MsgChatTransferClient
	mqclient.MsgReadTransferClient
}

func NewServiceContext(cfg config.Config) *ServiceContext {
	return &ServiceContext{
		Config:                cfg,
		MsgChatTransferClient: mqclient.NewMsgChatTransferClient(cfg.MsgChatTransfer.Addrs, cfg.MsgChatTransfer.Topic),
		MsgReadTransferClient: mqclient.NewMsgReadTransferClient(cfg.MsgReadTransfer.Addrs, cfg.MsgReadTransfer.Topic),
		ChatLogModel:          immodels.MustChatLogModel(cfg.Mongo.Url, cfg.Mongo.Db),
	}
}
