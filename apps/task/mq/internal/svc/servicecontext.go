package svc

import (
	"context"
	"fmt"
	"time"

	"ccg-chat/apps/im/immodels"
	"ccg-chat/apps/social/rpc/socialclient"
	"ccg-chat/apps/task/mq/internal/config"
	"ccg-chat/pkg/kafkax"
	"github.com/segmentio/kafka-go"
	"github.com/zeromicro/go-zero/zrpc"
)

type Publisher interface {
	PublishJSON(ctx context.Context, key string, value any, headers ...kafka.Header) error
}

type closer interface {
	Close() error
}

type ServiceContext struct {
	Config           config.Config
	MessageStore     immodels.MessageStore
	DeliveryProducer Publisher
	Social           socialclient.Social
}

func NewServiceContext(c config.Config) (*ServiceContext, error) {
	messageStore := immodels.NewMessageStore(c.Mongo.Url, c.Mongo.Db)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := messageStore.EnsureIndexes(ctx); err != nil {
		return nil, fmt.Errorf("ensuring message indexes: %w", err)
	}
	deliveryProducer, err := kafkax.NewProducer(kafkax.ProducerConfig{
		Brokers: c.Kafka.Brokers, Topic: c.Kafka.DeliveryTopic,
	})
	if err != nil {
		return nil, err
	}
	return &ServiceContext{
		Config:           c,
		MessageStore:     messageStore,
		DeliveryProducer: deliveryProducer,
		Social:           socialclient.NewSocial(zrpc.MustNewClient(c.SocialRpc)),
	}, nil
}

func (svc *ServiceContext) Stop() {
	if svc == nil || svc.DeliveryProducer == nil {
		return
	}
	if c, ok := svc.DeliveryProducer.(closer); ok {
		_ = c.Close()
	}
}
