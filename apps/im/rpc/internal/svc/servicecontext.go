package svc

import (
	"ccg-chat/apps/im/immodels"
	"ccg-chat/apps/im/rpc/internal/config"
)

type ServiceContext struct {
	Config config.Config
	immodels.MessageStore
	immodels.ConversationsModel
}

func NewServiceContext(c config.Config) *ServiceContext {
	return &ServiceContext{
		Config:             c,
		MessageStore:       immodels.MustMessageStore(c.Mongo.Url, c.Mongo.Db),
		ConversationsModel: immodels.MustConversationsModel(c.Mongo.Url, c.Mongo.Db),
	}
}
