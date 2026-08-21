package conversation

import (
	"context"
	"errors"
	"fmt"
	"time"

	"ccg-chat/apps/im/ws/internal/svc"
	"ccg-chat/apps/im/ws/websocket"
	"ccg-chat/apps/im/ws/ws"
	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/imcontract"
	"ccg-chat/pkg/wuid"
	"github.com/mitchellh/mapstructure"
)

const (
	membershipCheckTimeout = 5 * time.Second
	maxMessageContentBytes = 16 << 10
	maxClientMessageID     = 64
)

func Chat(svcCtx *svc.ServiceContext) websocket.HandlerFunc {
	return func(srv *websocket.Server, conn *websocket.Conn, msg *websocket.Message) {
		started := time.Now()
		var data ws.Chat
		if err := decodeChat(msg.Data, &data); err != nil {
			_ = srv.Send(websocket.NewErrMessage(err), conn)
			return
		}
		if data.ClientMsgId == "" || len(data.ClientMsgId) > maxClientMessageID {
			_ = srv.Send(websocket.NewErrMessage(errors.New("clientMsgId is required and must not exceed 64 bytes")), conn)
			return
		}
		if len(data.Msg.Content) > maxMessageContentBytes {
			_ = srv.Send(websocket.NewErrMessage(errors.New("message content exceeds 16KiB")), conn)
			return
		}
		if !svcCtx.AllowUserChat(conn.Uid) || (data.ChatType == constants.GroupChatType && !svcCtx.AllowGroupChat(data.RecvId)) {
			_ = srv.Send(websocket.NewErrMessage(errors.New("message rate limit exceeded")), conn)
			return
		}
		memberVersion, err := validateSender(conn, svcCtx, &data)
		if err != nil {
			_ = srv.Send(websocket.NewErrMessage(err), conn)
			return
		}
		command := imcontract.ChatCommand{
			ConversationID: data.ConversationId, ChatType: data.ChatType,
			SendID: conn.Uid, RecvID: data.RecvId, ClientMsgID: data.ClientMsgId,
			MessageType: data.Msg.MType, Content: data.Msg.Content,
			SendTime: time.Now().UnixNano(), MemberVersion: memberVersion,
		}
		pubCtx, cancelPub := context.WithTimeout(context.Background(), 5*time.Second)
		err = svcCtx.ChatProducer.PublishJSON(pubCtx, command.ConversationID, command)
		cancelPub()
		if err != nil {
			_ = srv.Send(websocket.NewErrMessage(err), conn)
			return
		}
		acceptedLatency.Observe(time.Since(started).Milliseconds(), fmt.Sprint(int(data.ChatType)))
		_ = srv.Send(&websocket.Message{
			FrameType: websocket.FrameData, Method: "conversation.accepted",
			Data: ws.ChatReceipt{
				ClientMsgId: data.ClientMsgId, ConversationId: data.ConversationId, Status: "accepted",
			},
		}, conn)
	}
}

func MarkRead(svcCtx *svc.ServiceContext) websocket.HandlerFunc {
	return func(srv *websocket.Server, conn *websocket.Conn, msg *websocket.Message) {
		var data ws.MarkRead
		if err := decodeMarkRead(msg.Data, &data); err != nil {
			_ = srv.Send(websocket.NewErrMessage(err), conn)
			return
		}
		if conn.Uid == "" || data.ConversationId == "" || data.LastReadSeq <= 0 {
			_ = srv.Send(websocket.NewErrMessage(errors.New("conversationId and positive lastReadSeq are required")), conn)
			return
		}
		if !svcCtx.AllowRead(conn.Uid) {
			_ = srv.Send(websocket.NewErrMessage(errors.New("read cursor rate limit exceeded")), conn)
			return
		}
		switch data.ChatType {
		case constants.SingleChatType:
			if data.RecvId == "" || wuid.CombineId(conn.Uid, data.RecvId) != data.ConversationId {
				_ = srv.Send(websocket.NewErrMessage(errors.New("invalid single conversation")), conn)
				return
			}
		case constants.GroupChatType:
			ctx, cancel := context.WithTimeout(conn.Context(), membershipCheckTimeout)
			member, _, err := svcCtx.CheckGroupMember(ctx, data.ConversationId, conn.Uid)
			cancel()
			if err != nil || !member {
				_ = srv.Send(websocket.NewErrMessage(errors.New("not a member of this group")), conn)
				return
			}
		default:
			_ = srv.Send(websocket.NewErrMessage(errors.New("invalid chat type")), conn)
			return
		}
		command := imcontract.ReadCommand{
			ConversationID: data.ConversationId, ChatType: data.ChatType,
			UserID: conn.Uid, LastReadSeq: data.LastReadSeq,
		}
		readCtx, cancelRead := context.WithTimeout(context.Background(), 5*time.Second)
		err := svcCtx.ReadProducer.PublishJSON(readCtx, data.ConversationId+":"+conn.Uid, command)
		cancelRead()
		if err != nil {
			_ = srv.Send(websocket.NewErrMessage(err), conn)
		}
	}
}

func validateSender(conn *websocket.Conn, svcCtx *svc.ServiceContext, data *ws.Chat) (int64, error) {
	if conn.Uid == "" || data.RecvId == "" {
		return 0, errors.New("unauthorized connection or missing recvId")
	}
	switch data.ChatType {
	case constants.SingleChatType:
		if data.RecvId == conn.Uid {
			return 0, errors.New("cannot send message to self")
		}
		data.ConversationId = wuid.CombineId(conn.Uid, data.RecvId)
		return 0, nil
	case constants.GroupChatType:
		data.ConversationId = data.RecvId
		ctx, cancel := context.WithTimeout(conn.Context(), membershipCheckTimeout)
		defer cancel()
		member, version, err := svcCtx.CheckGroupMember(ctx, data.ConversationId, conn.Uid)
		if err != nil {
			return 0, errors.New("failed to verify group membership")
		}
		if !member {
			return 0, errors.New("not a member of this group")
		}
		return version, nil
	default:
		return 0, errors.New("invalid chat type")
	}
}

func decodeChat(input any, target *ws.Chat) error {
	switch v := input.(type) {
	case ws.Chat:
		*target = v
		return nil
	case *ws.Chat:
		if v == nil {
			return errors.New("nil chat data")
		}
		*target = *v
		return nil
	default:
		return mapstructure.Decode(input, target)
	}
}

func decodeMarkRead(input any, target *ws.MarkRead) error {
	switch v := input.(type) {
	case ws.MarkRead:
		*target = v
		return nil
	case *ws.MarkRead:
		if v == nil {
			return errors.New("nil mark read data")
		}
		*target = *v
		return nil
	default:
		return mapstructure.Decode(input, target)
	}
}
