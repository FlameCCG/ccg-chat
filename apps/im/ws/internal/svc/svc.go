package svc

import (
	"context"
	"errors"
	"sync"
	"time"

	"ccg-chat/apps/im/ws/internal/config"
	"ccg-chat/apps/social/rpc/socialclient"
	"ccg-chat/pkg/kafkax"
	"github.com/segmentio/kafka-go"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/zrpc"
)

const membershipCacheTTL = 30 * time.Second

type JSONPublisher interface {
	PublishJSON(ctx context.Context, key string, value any, headers ...kafka.Header) error
}

type publisherCloser interface {
	Close() error
}

type membershipCacheEntry struct {
	member  bool
	version int64
	expires time.Time
}

type ServiceContext struct {
	Config       config.Config
	ChatProducer JSONPublisher
	ReadProducer JSONPublisher
	socialclient.Social
	*redis.Redis

	membershipMu     sync.RWMutex
	memberships      map[string]membershipCacheEntry
	userChatLimiter  *keyedLimiter
	groupChatLimiter *keyedLimiter
	readLimiter      *keyedLimiter
	limiterOnce      sync.Once
}

func NewServiceContext(cfg config.Config) (*ServiceContext, error) {
	chatProducer, err := kafkax.NewProducer(kafkax.ProducerConfig{
		Brokers: cfg.Kafka.Brokers, Topic: cfg.Kafka.ChatCommandTopic,
	})
	if err != nil {
		return nil, err
	}
	readProducer, err := kafkax.NewProducer(kafkax.ProducerConfig{
		Brokers: cfg.Kafka.Brokers, Topic: cfg.Kafka.ReadCommandTopic,
	})
	if err != nil {
		_ = chatProducer.Close()
		return nil, err
	}
	return &ServiceContext{
		Config: cfg, ChatProducer: chatProducer, ReadProducer: readProducer,
		Social: socialclient.NewSocial(zrpc.MustNewClient(cfg.SocialRpc)),
		Redis:  redis.MustNewRedis(cfg.Redisx), memberships: make(map[string]membershipCacheEntry),
		userChatLimiter: newKeyedLimiter(100, 200), groupChatLimiter: newKeyedLimiter(200, 500),
		readLimiter: newKeyedLimiter(50, 100),
	}, nil
}

func (svc *ServiceContext) AllowUserChat(userID string) bool {
	svc.ensureLimiters()
	return svc.userChatLimiter.Allow(userID)
}

func (svc *ServiceContext) AllowGroupChat(groupID string) bool {
	svc.ensureLimiters()
	return svc.groupChatLimiter.Allow(groupID)
}

func (svc *ServiceContext) AllowRead(userID string) bool {
	svc.ensureLimiters()
	return svc.readLimiter.Allow(userID)
}

func (svc *ServiceContext) ensureLimiters() {
	svc.limiterOnce.Do(func() {
		if svc.userChatLimiter == nil {
			svc.userChatLimiter = newKeyedLimiter(100, 200)
		}
		if svc.groupChatLimiter == nil {
			svc.groupChatLimiter = newKeyedLimiter(200, 500)
		}
		if svc.readLimiter == nil {
			svc.readLimiter = newKeyedLimiter(50, 100)
		}
	})
}

const maxMemberships = 100_000

func (svc *ServiceContext) CheckGroupMember(ctx context.Context, groupID, userID string) (bool, int64, error) {
	key := groupID + "\x00" + userID
	now := time.Now()
	svc.membershipMu.RLock()
	entry, ok := svc.memberships[key]
	svc.membershipMu.RUnlock()
	if ok && now.Before(entry.expires) {
		return entry.member, entry.version, nil
	}
	response, err := svc.Social.CheckGroupMember(ctx, &socialclient.CheckGroupMemberReq{GroupId: groupID, UserId: userID})
	if err != nil {
		return false, 0, err
	}
	entry = membershipCacheEntry{member: response.GetIsMember(), version: response.GetMemberVersion(), expires: now.Add(membershipCacheTTL)}
	svc.membershipMu.Lock()
	svc.pruneMembershipsLocked(now)
	svc.memberships[key] = entry
	svc.membershipMu.Unlock()
	return entry.member, entry.version, nil
}

func (svc *ServiceContext) SetGroupMemberCache(groupID, userID string, member bool, version int64) {
	now := time.Now()
	svc.membershipMu.Lock()
	svc.pruneMembershipsLocked(now)
	svc.memberships[groupID+"\x00"+userID] = membershipCacheEntry{
		member:  member,
		version: version,
		expires: now.Add(5 * time.Minute),
	}
	svc.membershipMu.Unlock()
}

func (svc *ServiceContext) pruneMembershipsLocked(now time.Time) {
	if len(svc.memberships) >= maxMemberships {
		for key, entry := range svc.memberships {
			if now.After(entry.expires) || len(svc.memberships) >= maxMemberships {
				delete(svc.memberships, key)
			}
			if len(svc.memberships) < maxMemberships {
				break
			}
		}
	}
}

func (svc *ServiceContext) InvalidateGroupMembership(groupID, userID string) {
	svc.membershipMu.Lock()
	delete(svc.memberships, groupID+"\x00"+userID)
	svc.membershipMu.Unlock()
}

func (svc *ServiceContext) Stop() {
	if svc == nil {
		return
	}
	var errs []error
	if closer, ok := svc.ChatProducer.(publisherCloser); ok {
		errs = append(errs, closer.Close())
	}
	if closer, ok := svc.ReadProducer.(publisherCloser); ok {
		errs = append(errs, closer.Close())
	}
	_ = errors.Join(errs...)
}
