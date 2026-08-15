package msgTransfer

import (
	"context"
	"encoding/json"
	"errors"

	"easy-chat/ccg-chat/apps/im/immodels"
	"easy-chat/ccg-chat/apps/im/ws/websocket"
	"easy-chat/ccg-chat/apps/im/ws/ws"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/apps/task/mq/internal/svc"
	"easy-chat/ccg-chat/apps/task/mq/mq"
	"easy-chat/ccg-chat/pkg/bitmap"
	"easy-chat/ccg-chat/pkg/constants"
)

type MsgChatTransfer struct {
	*baseMsgTransfer
}

func NewMsgChatTransfer(svc *svc.ServiceContext) *MsgChatTransfer {
	return &MsgChatTransfer{
		NewBaseMsgTransfer(svc),
	}
}

func (m *MsgChatTransfer) Consume(ctx context.Context, key string, value string) error {
	var data mq.MsgChatTransfer
	if err := json.Unmarshal([]byte(value), &data); err != nil {
		return err
	}
	// Defense-in-depth authorization: even if the gateway is bypassed or a
	// forged Kafka record is injected, the consumer refuses messages that do
	// not match a real conversation member.
	if err := m.validate(ctx, &data); err != nil {
		m.Errorf("chat transfer validation failed err: %v", err)
		return err
	}

	chatLog, inserted, err := m.addChatLog(ctx, &data)
	if err != nil {
		m.Errorf("addChatLog err: %v", err)
		return err
	}
	m.Infof("chat log durable clientMsgId: %v msgId: %v inserted: %v", data.ClientMsgId, chatLog.ID.Hex(), inserted)

	// Business receipt: durable Mongo write completed with server msgId.
	// This is separate from the transport ACK and from the "accepted" receipt
	// sent by the gateway when Kafka accepted the record.
	m.sendPersisted(&data, chatLog.ID.Hex())

	return m.Transfer(ctx, &ws.Push{
		MsgId:          chatLog.ID.Hex(),
		ConversationId: data.ConversationId,
		ChatType:       data.ChatType,
		SendId:         data.SendId,
		RecvId:         data.RecvId,
		RecvIds:        data.RecvIds,
		SendTime:       data.SendTime,
		MType:          data.MType,
		Content:        data.Content,
	})
}

func (m *MsgChatTransfer) validate(ctx context.Context, data *mq.MsgChatTransfer) error {
	if err := validateChatMessage(data); err != nil {
		return err
	}
	if data.ChatType != constants.GroupChatType {
		return nil
	}
	users, err := m.svcCtx.Social.GroupUsers(ctx, &socialclient.GroupUsersReq{GroupId: data.ConversationId})
	if err != nil {
		return err
	}
	for _, member := range users.GetList() {
		if member.GetUserId() == data.SendId {
			return nil
		}
	}
	return errors.New("sender is not a group member")
}

func (m *MsgChatTransfer) addChatLog(ctx context.Context, data *mq.MsgChatTransfer) (*immodels.ChatLog, bool, error) {
	chatLog := &immodels.ChatLog{
		ConversationId: data.ConversationId,
		SendId:         data.SendId,
		RecvId:         data.RecvId,
		ChatType:       data.ChatType,
		MsgFrom:        0,
		MsgType:        data.MType,
		MsgContent:     data.Content,
		SendTime:       data.SendTime,
		ClientMsgId:    data.ClientMsgId,
	}

	readRecords := bitmap.NewBitmap(0)
	readRecords.Set(data.SendId)
	chatLog.ReadRecords = readRecords.Export()
	chatLog.ReadUsers = []string{data.SendId}

	inserted, chatLog, err := m.svcCtx.ChatLogModel.InsertUnique(ctx, chatLog)
	if err != nil {
		return nil, false, err
	}
	if !inserted {
		// BUG-009 retry path: the chat log already exists. Do not increment
		// the conversation counter again; just re-push the same server msgId.
		return chatLog, false, nil
	}

	if err := m.svcCtx.ConversationModel.UpdateMsg(ctx, chatLog); err != nil {
		return nil, true, err
	}
	return chatLog, true, nil
}

func (m *MsgChatTransfer) sendPersisted(data *mq.MsgChatTransfer, msgId string) {
	if data.ClientMsgId == "" {
		return
	}
	if err := m.svcCtx.WsClient.Send(websocket.Message{
		FrameType: websocket.FrameData,
		Method:    "conversation.persisted",
		FormId:    constants.SYSTEM_ROOT_UID,
		Data: ws.ChatReceipt{
			ClientMsgId:    data.ClientMsgId,
			ConversationId: data.ConversationId,
			SendId:         data.SendId,
			MsgId:          msgId,
			Status:         "persisted",
		},
	}); err != nil {
		m.Infof("send persisted receipt failed clientMsgId: %v err: %v", data.ClientMsgId, err)
	}
}
