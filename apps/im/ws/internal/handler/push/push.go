package push

import (
	"errors"

	"easy-chat/ccg-chat/apps/im/ws/internal/svc"
	"easy-chat/ccg-chat/apps/im/ws/websocket"
	"easy-chat/ccg-chat/apps/im/ws/ws"
	"easy-chat/ccg-chat/pkg/constants"
	"github.com/mitchellh/mapstructure"
)

// Push is called by the task-mq system client. Only the system connection
// may invoke it; ordinary users cannot inject messages to arbitrary peers.
func Push(svc *svc.ServiceContext) websocket.HandlerFunc {
	return func(srv *websocket.Server, conn *websocket.Conn, msg *websocket.Message) {
		if conn.Uid != constants.SYSTEM_ROOT_UID {
			return
		}
		var data ws.Push
		if err := mapstructure.Decode(msg.Data, &data); err != nil {
			srv.Infof("invalid push payload: %v", err)
			return
		}
		sconn := srv.GetConn(data.SendId)
		switch data.ChatType {
		case constants.SingleChatType:
			if err := single(srv, &data, data.RecvId); err != nil {
				_ = srv.Send(websocket.NewErrMessage(err), sconn)
			}
		case constants.GroupChatType:
			if err := group(srv, &data, data.RecvIds); err != nil {
				_ = srv.Send(websocket.NewErrMessage(err), sconn)
			}
		default:
			srv.Infof("push ignored invalid chat type: %v", data.ChatType)
		}
	}
}

func single(srv *websocket.Server, data *ws.Push, recvId string) error {
	tconns := srv.GetConns(recvId)
	if len(tconns) == 0 {
		return nil
	}
	srv.Infof("push msg to %v count %d", recvId, len(tconns))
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
	}), tconns...)
}

func group(srv *websocket.Server, data *ws.Push, recvIds []string) error {
	if len(recvIds) == 0 {
		return errors.New("group push has no recipients")
	}
	for _, recvId := range recvIds {
		if recvId == data.SendId {
			continue
		}
		if err := single(srv, data, recvId); err != nil {
			srv.Infof("group push failed recvId: %v err: %v", recvId, err)
		}
	}
	return nil
}
