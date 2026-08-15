package conversation

import (
	"context"
	"errors"
	"time"

	"easy-chat/ccg-chat/apps/im/ws/internal/svc"
	"easy-chat/ccg-chat/apps/im/ws/websocket"
	"easy-chat/ccg-chat/apps/im/ws/ws"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/apps/task/mq/mq"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/wuid"
	"github.com/mitchellh/mapstructure"
)

const membershipCheckTimeout = 5 * time.Second

func Chat(svc *svc.ServiceContext) websocket.HandlerFunc {
	return func(srv *websocket.Server, conn *websocket.Conn, msg *websocket.Message) {
		var data ws.Chat
		if err := mapstructure.Decode(msg.Data, &data); err != nil {
			srv.Send(websocket.NewErrMessage(err), conn)
			return
		}
		if err := validateSender(srv, conn, svc, &data); err != nil {
			srv.Send(websocket.NewErrMessage(err), conn)
			return
		}

		clientMsgId := data.Msg.MsgId
		if clientMsgId == "" {
			clientMsgId = msg.Id
		}
		if clientMsgId == "" {
			srv.Send(websocket.NewErrMessage(errors.New("msg.msgId/clientMsgId is required for idempotent delivery")), conn)
			return
		}

		err := svc.MsgChatTransferClient.Push(context.Background(), &mq.MsgChatTransfer{
			ConversationId: data.ConversationId,
			ChatType:       data.ChatType,
			SendId:         conn.Uid,
			RecvId:         data.RecvId,
			SendTime:       time.Now().UnixNano(),
			MType:          data.Msg.MType,
			Content:        data.Msg.Content,
			ClientMsgId:    clientMsgId,
		})
		if err != nil {
			srv.Send(websocket.NewErrMessage(err), conn)
			return
		}

		// Transport ACK (if enabled) only means the frame reached the WS
		// server. This business frame tells the client that Kafka accepted
		// the message; persisted receipt follows from the consumer.
		_ = srv.Send(&websocket.Message{
			FrameType: websocket.FrameData,
			Method:    "conversation.accepted",
			Data: ws.ChatReceipt{
				ClientMsgId:    clientMsgId,
				ConversationId: data.ConversationId,
				Status:         "accepted",
			},
		}, conn)
	}
}

func MarkRead(svc *svc.ServiceContext) websocket.HandlerFunc {
	return func(srv *websocket.Server, conn *websocket.Conn, msg *websocket.Message) {
		var data ws.MarkRead
		if err := mapstructure.Decode(msg.Data, &data); err != nil {
			srv.Send(websocket.NewErrMessage(err), conn)
			return
		}
		if conn.Uid == "" {
			srv.Send(websocket.NewErrMessage(errors.New("unauthorized connection")), conn)
			return
		}
		if len(data.MsgIds) == 0 {
			return
		}
		switch data.ChatType {
		case constants.SingleChatType:
			if data.RecvId == "" {
				srv.Send(websocket.NewErrMessage(errors.New("recvId is required")), conn)
				return
			}
			data.ConversationId = wuid.CombineId(conn.Uid, data.RecvId)
		case constants.GroupChatType:
			if data.RecvId == "" {
				data.RecvId = data.ConversationId
			}
			if data.RecvId == "" {
				srv.Send(websocket.NewErrMessage(errors.New("groupId is required")), conn)
				return
			}
			data.ConversationId = data.RecvId
			ctx, cancel := context.WithTimeout(context.Background(), membershipCheckTimeout)
			defer cancel()
			ok, err := isGroupMember(ctx, svc, data.ConversationId, conn.Uid)
			if err != nil {
				srv.Send(websocket.NewErrMessage(errors.New("failed to verify group membership")), conn)
				return
			}
			if !ok {
				srv.Send(websocket.NewErrMessage(errors.New("not a member of this group")), conn)
				return
			}
		default:
			srv.Send(websocket.NewErrMessage(errors.New("invalid chat type")), conn)
			return
		}
		err := svc.MsgReadTransferClient.Push(context.Background(), &mq.MsgMarkRead{
			ChatType:       data.ChatType,
			ConversationId: data.ConversationId,
			SendId:         conn.Uid,
			RecvId:         data.RecvId,
			MsgIds:         data.MsgIds,
		})
		if err != nil {
			srv.Send(websocket.NewErrMessage(err), conn)
			return
		}
	}
}

// Persisted is invoked by the task-mq consumer through the system WS client
// after the chat log has been durably written. It routes the receipt back to
// the sender's live connection, if any.
func Persisted(svc *svc.ServiceContext) websocket.HandlerFunc {
	return func(srv *websocket.Server, conn *websocket.Conn, msg *websocket.Message) {
		if conn.Uid != constants.SYSTEM_ROOT_UID {
			return
		}
		var receipt ws.ChatReceipt
		if err := mapstructure.Decode(msg.Data, &receipt); err != nil || receipt.ClientMsgId == "" {
			srv.Infof("invalid persisted receipt data: %v", msg.Data)
			return
		}
		tconn := srv.GetConn(receipt.SendId)
		if tconn == nil {
			return
		}
		_ = srv.Send(&websocket.Message{
			FrameType: websocket.FrameData,
			Method:    "conversation.persisted",
			Data:      receipt,
		}, tconn)
	}
}

func validateSender(srv *websocket.Server, conn *websocket.Conn, svc *svc.ServiceContext, data *ws.Chat) error {
	if conn.Uid == "" {
		return errors.New("unauthorized connection")
	}
	if data.RecvId == "" {
		return errors.New("recvId is required")
	}

	switch data.ChatType {
	case constants.SingleChatType:
		if data.RecvId == conn.Uid {
			return errors.New("cannot send message to self")
		}
		// The server derives the conversation id; a forged id is ignored.
		data.ConversationId = wuid.CombineId(conn.Uid, data.RecvId)
		return nil
	case constants.GroupChatType:
		data.ConversationId = data.RecvId
		ctx, cancel := context.WithTimeout(context.Background(), membershipCheckTimeout)
		defer cancel()
		ok, err := isGroupMember(ctx, svc, data.ConversationId, conn.Uid)
		if err != nil {
			return errors.New("failed to verify group membership")
		}
		if !ok {
			return errors.New("not a member of this group")
		}
		return nil
	default:
		return errors.New("invalid chat type")
	}
}

func isGroupMember(ctx context.Context, svc *svc.ServiceContext, groupId, uid string) (bool, error) {
	users, err := svc.Social.GroupUsers(ctx, &socialclient.GroupUsersReq{GroupId: groupId})
	if err != nil {
		return false, err
	}
	for _, member := range users.GetList() {
		if member.GetUserId() == uid {
			return true, nil
		}
	}
	return false, nil
}
