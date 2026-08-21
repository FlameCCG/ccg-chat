package svc

import (
	"context"

	"ccg-chat/apps/social/rpc/internal/config"
	"ccg-chat/apps/social/socialmodels"
	"ccg-chat/pkg/kafkax"
	"github.com/segmentio/kafka-go"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
)

type Publisher interface {
	PublishJSON(ctx context.Context, key string, value any, headers ...kafka.Header) error
}

type ServiceContext struct {
	Config config.Config
	socialmodels.FriendsModel
	socialmodels.FriendRequestsModel
	socialmodels.GroupsModel
	socialmodels.GroupMembersModel
	socialmodels.GroupRequestsModel
	MembershipProducer Publisher
}

func NewServiceContext(c config.Config) *ServiceContext {
	sqlConn := sqlx.NewMysql(c.Mysql.DataSource)
	var membershipProducer Publisher
	if len(c.MembershipKafka.Brokers) > 0 && c.MembershipKafka.Topic != "" {
		producer, err := kafkax.NewProducer(kafkax.ProducerConfig{
			Brokers: c.MembershipKafka.Brokers,
			Topic:   c.MembershipKafka.Topic,
		})
		if err != nil {
			logx.Errorf("failed to create membership kafka producer: %v", err)
		} else {
			membershipProducer = producer
		}
	}
	return &ServiceContext{
		Config:              c,
		FriendsModel:        socialmodels.NewFriendsModel(sqlConn, c.Cache),
		FriendRequestsModel: socialmodels.NewFriendRequestsModel(sqlConn, c.Cache),
		GroupsModel:         socialmodels.NewGroupsModel(sqlConn, c.Cache),
		GroupMembersModel:   socialmodels.NewGroupMembersModel(sqlConn, c.Cache),
		GroupRequestsModel:  socialmodels.NewGroupRequestsModel(sqlConn, c.Cache),
		MembershipProducer:  membershipProducer,
	}
}
