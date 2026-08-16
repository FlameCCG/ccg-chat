package svc

import (
	"context"
	"net/http"
	"time"

	"easy-chat/ccg-chat/apps/im/immodels"
	"easy-chat/ccg-chat/apps/im/ws/websocket"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/apps/task/mq/internal/config"
	"easy-chat/ccg-chat/pkg/constants"
	"github.com/zeromicro/go-queue/kq"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/zrpc"
)

// deadLetterPushTimeout 限制死信转投的耗时，失败只记日志，
// 不阻塞也不改变主流程的位点提交决策。
const deadLetterPushTimeout = 5 * time.Second

// DeadLetterPusher 把无法正常消费的消息原样转投到死信 topic，供审计与
// 重放（重放 = 把消息重新发布回原 topic）。未配置时为 nil，Push 是 no-op。
type DeadLetterPusher struct {
	topic  string
	pusher *kq.Pusher
}

func NewDeadLetterPusher(brokers []string, topic string) *DeadLetterPusher {
	if topic == "" || len(brokers) == 0 {
		return nil
	}
	return &DeadLetterPusher{topic: topic, pusher: kq.NewPusher(brokers, topic)}
}

// Push 转投原始消息（value 保持原样，不附加元数据，保证可直接重放）。
// nil 接收者安全；尽力而为，失败仅返回错误由调用方记日志。
func (p *DeadLetterPusher) Push(ctx context.Context, value string) error {
	if p == nil || p.pusher == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, deadLetterPushTimeout)
	defer cancel()
	return p.pusher.Push(ctx, value)
}

type ServiceContext struct {
	config.Config
	WsClient websocket.Client
	*redis.Redis
	immodels.ChatLogModel
	immodels.ConversationModel
	socialclient.Social
	// DeadLetterChat/DeadLetterRead 分别对应两个消费 topic 的死信通道
	DeadLetterChat *DeadLetterPusher
	DeadLetterRead *DeadLetterPusher
}

func (svc *ServiceContext) GetSystemToken() (string, error) {
	return svc.Redis.Get(constants.REDIS_SYSTEM_ROOT_TOKEN)
}

func NewServiceContext(c config.Config) *ServiceContext {
	svc := &ServiceContext{
		Config:            c,
		Redis:             redis.MustNewRedis(c.Redisx),
		ChatLogModel:      immodels.MustChatLogModel(c.Mongo.Url, c.Mongo.Db),
		ConversationModel: immodels.MustConversationModel(c.Mongo.Url, c.Mongo.Db),
		Social:            socialclient.NewSocial(zrpc.MustNewClient(c.SocialRpc)),
		DeadLetterChat:    NewDeadLetterPusher(c.MsgChatTransfer.Brokers, c.DeadLetter.ChatTopic),
		DeadLetterRead:    NewDeadLetterPusher(c.MsgReadTransfer.Brokers, c.DeadLetter.ReadTopic),
	}
	if _, err := svc.GetSystemToken(); err != nil {
		panic(err)
	}
	// 每次拨号时重新从 Redis 读取系统令牌：令牌由 user rpc 周期性重铸，
	// 启动时读取一次的旧令牌在续期后会认证失败并导致推送静默丢失。
	svc.WsClient = websocket.MustNewClient(c.Ws.Host,
		websocket.WithClientHeaderFunc(func() http.Header {
			token, err := svc.GetSystemToken()
			if err != nil {
				logx.Errorf("get system root token error: %v", err)
			}
			header := http.Header{}
			header.Set("Authorization", token)
			return header
		}),
		websocket.WithClientTimeouts(10*time.Second, 10*time.Second),
	)
	return svc
}
