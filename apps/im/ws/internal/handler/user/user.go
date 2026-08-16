package user

import (
	"context"
	"errors"
	"time"

	"easy-chat/ccg-chat/apps/im/ws/internal/svc"
	"easy-chat/ccg-chat/apps/im/ws/websocket"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
)

const friendListTimeout = 5 * time.Second

func OnLine(svc *svc.ServiceContext) websocket.HandlerFunc {
	return func(srv *websocket.Server, conn *websocket.Conn, message *websocket.Message) {
		uids := srv.GetUsers()
		u := srv.GetUsers(conn)
		if len(u) == 0 || u[0] == "" {
			_ = srv.Send(websocket.NewErrMessage(errors.New("connection is not bound to a user")), conn)
			srv.Close(conn)
			return
		}

		// 全量在线用户对任意客户端可见是隐私泄漏：只返回与调用者存在
		// 好友关系的用户（群成员在线走群维度的专用接口）。
		friends := friendUidSet(svc, u[0])
		online := make([]string, 0, len(uids))
		for _, uid := range uids {
			if uid != "" && uid != u[0] && friends[uid] {
				online = append(online, uid)
			}
		}
		if err := srv.Send(websocket.NewMessage(u[0], online), conn); err != nil {
			srv.Infof("send online users failed uid: %v err: %v", u[0], err)
		}
	}
}

// friendUidSet 返回该用户的好友集合；社交服务不可用时返回空集合，
// 宁可少返回在线用户，也不泄露无关系用户的在线状态。
func friendUidSet(svc *svc.ServiceContext, uid string) map[string]bool {
	ctx, cancel := context.WithTimeout(context.Background(), friendListTimeout)
	defer cancel()
	friends, err := svc.Social.FriendList(ctx, &socialclient.FriendListReq{UserId: uid})
	if err != nil {
		return map[string]bool{}
	}
	set := make(map[string]bool, len(friends.GetList()))
	for _, f := range friends.GetList() {
		if f.GetFriendUid() != "" {
			set[f.GetFriendUid()] = true
		}
	}
	return set
}
