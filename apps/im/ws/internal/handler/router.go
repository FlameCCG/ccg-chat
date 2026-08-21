package handler

import (
	"ccg-chat/apps/im/ws/internal/handler/conversation"
	"ccg-chat/apps/im/ws/internal/handler/user"
	"ccg-chat/apps/im/ws/internal/svc"
	"ccg-chat/apps/im/ws/websocket"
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
	})
}
