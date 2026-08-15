package handler

import (
	"easy-chat/ccg-chat/apps/im/ws/internal/handler/conversation"
	"easy-chat/ccg-chat/apps/im/ws/internal/handler/push"
	"easy-chat/ccg-chat/apps/im/ws/internal/handler/user"
	"easy-chat/ccg-chat/apps/im/ws/internal/svc"
	"easy-chat/ccg-chat/apps/im/ws/websocket"
)

func RegisterHandlers(srv *websocket.Server, svc *svc.ServiceContext) {
	srv.AddRoute([]websocket.Route{
		{
			Method:  "user.online",
			Handler: user.OnLine(svc),
		},
		{
			Method:  "conversation.chat",
			Handler: conversation.Chat(svc),
		},
		{
			Method:  "conversation.markRead",
			Handler: conversation.MarkRead(svc),
		},
		{
			Method:  "push",
			Handler: push.Push(svc),
		},
		{
			Method:  "conversation.persisted",
			Handler: conversation.Persisted(svc),
		},
	})
}
