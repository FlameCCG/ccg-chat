package user

import (
	"errors"

	"easy-chat/ccg-chat/apps/im/ws/internal/svc"
	"easy-chat/ccg-chat/apps/im/ws/websocket"
)

func OnLine(svc *svc.ServiceContext) websocket.HandlerFunc {
	return func(srv *websocket.Server, conn *websocket.Conn, message *websocket.Message) {
		uids := srv.GetUsers()
		u := srv.GetUsers(conn)
		if len(u) == 0 || u[0] == "" {
			_ = srv.Send(websocket.NewErrMessage(errors.New("connection is not bound to a user")), conn)
			srv.Close(conn)
			return
		}
		if err := srv.Send(websocket.NewMessage(u[0], uids), conn); err != nil {
			srv.Infof("send online users failed uid: %v err: %v", u[0], err)
		}
	}
}
