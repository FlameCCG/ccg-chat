package push

import (
	"easy-chat/ccg-chat/apps/im/ws/internal/svc"
	"easy-chat/ccg-chat/apps/im/ws/websocket"
	"easy-chat/ccg-chat/apps/im/ws/ws"
	"easy-chat/ccg-chat/pkg/constants"
	"github.com/mitchellh/mapstructure"
)

// kafka的消费方回把消息发到这里
func Push(svc *svc.ServiceContext) websocket.HandlerFunc {
	return func(srv *websocket.Server, conn *websocket.Conn, msg *websocket.Message) {
		var data ws.Push
		sconn := srv.GetConn(data.SendId)
		if err := mapstructure.Decode(msg.Data, &data); err != nil {
			srv.Send(websocket.NewErrMessage(err), sconn)
			return
		}
		switch data.ChatType {
		case constants.SingleChatType:
			if err := single(srv, &data, data.RecvId); err != nil {
				srv.Send(websocket.NewErrMessage(err), sconn)
			}
		case constants.GroupChatType:
			if err := group(srv, &data, data.RecvIds); err != nil {
				srv.Send(websocket.NewErrMessage(err), sconn)
			}
		}
	}
}

func single(srv *websocket.Server, data *ws.Push, recvId string) error {
	// 发送的目标
	tconns := srv.GetConn(recvId)
	// 离线的状态
	if tconns == nil {
		// todo 目标离线
		return nil
	}
	srv.Infof("push msg %v", data)
	return srv.Send(websocket.NewMessage(data.SendId, &ws.Chat{
		ConversationId: data.ConversationId,
		ChatType:       data.ChatType,
		SendTime:       data.SendTime,
		Msg: ws.Msg{
			ReadRecords: data.ReadRecords,
			MsgId:       data.MsgId,
			MType:       data.MType,
			Content:     data.Content,
		},
	}), tconns)
}

func group(srv *websocket.Server, data *ws.Push, recvIds []string) error {
	// todo 群聊
	for _, recvId := range recvIds {
		func(id string) {
			srv.Schedule(func() {
				single(srv, data, id)
			})
		}(recvId)
	}
	return nil
}
