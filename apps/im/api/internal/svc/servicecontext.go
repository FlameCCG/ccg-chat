package svc

import (
	"context"
	"ccg-chat/apps/im/api/internal/config"
	"ccg-chat/apps/im/rpc/imclient"
	"ccg-chat/apps/social/rpc/socialclient"
	"ccg-chat/apps/user/rpc/userclient"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/protobuf/proto"
	"sync"
	"time"
)

type ServiceContext struct {
	Config config.Config
	imclient.Im
	userclient.User
	socialclient.Social
	readDetailsMu sync.Mutex
	readDetails   map[string]readDetailsEntry
}

type readDetailsEntry struct {
	response *imclient.GetChatLogReadDetailsResp
	expires  time.Time
}

func NewServiceContext(c config.Config) *ServiceContext {
	return &ServiceContext{
		Config:      c,
		Im:          imclient.NewIm(zrpc.MustNewClient(c.ImRpc)),
		User:        userclient.NewUser(zrpc.MustNewClient(c.UserRpc)),
		Social:      socialclient.NewSocial(zrpc.MustNewClient(c.SocialRpc)),
		readDetails: make(map[string]readDetailsEntry),
	}
}

func (s *ServiceContext) CachedReadDetails(ctx context.Context, messageID string) (*imclient.GetChatLogReadDetailsResp, error) {
	now := time.Now()
	s.readDetailsMu.Lock()
	entry, ok := s.readDetails[messageID]
	s.readDetailsMu.Unlock()
	if ok && now.Before(entry.expires) {
		return proto.Clone(entry.response).(*imclient.GetChatLogReadDetailsResp), nil
	}
	response, err := s.Im.GetChatLogReadDetails(ctx, &imclient.GetChatLogReadDetailsReq{MsgId: messageID})
	if err != nil {
		return nil, err
	}
	s.readDetailsMu.Lock()
	s.readDetails[messageID] = readDetailsEntry{response: proto.Clone(response).(*imclient.GetChatLogReadDetailsResp), expires: now.Add(5 * time.Second)}
	if len(s.readDetails) > 10_000 {
		for key, value := range s.readDetails {
			if now.After(value.expires) {
				delete(s.readDetails, key)
			}
		}
	}
	s.readDetailsMu.Unlock()
	return response, nil
}
