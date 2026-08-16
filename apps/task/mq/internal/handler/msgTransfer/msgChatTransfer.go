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
		// 畸形消息是永久错误，重投也无法成功：转投死信（如已配置）供
		// 审计与重放，然后提交位点跳过。
		m.Errorf("chat transfer discard malformed message key: %v err: %v", key, err)
		m.deadLetter(ctx, m.svcCtx.DeadLetterChat, value, err)
		return nil
	}
	// Defense-in-depth authorization: even if the gateway is bypassed or a
	// forged Kafka record is injected, the consumer refuses messages that do
	// not match a real conversation member.
	if err := m.validate(ctx, &data); err != nil {
		// 格式/越权校验失败同样属于永久错误，重试只会无限循环。
		m.Errorf("chat transfer validation failed, discard err: %v", err)
		m.deadLetter(ctx, m.svcCtx.DeadLetterChat, value, err)
		return nil
	}

	// 以下为基础设施故障（Mongo/社交 RPC），返回错误保留位点，等待重投。
	chatLog, _, err := m.addChatLog(ctx, &data)
	if err != nil {
		m.Errorf("addChatLog err: %v", err)
		return err
	}
	m.Infof("chat log durable clientMsgId: %v msgId: %v", data.ClientMsgId, chatLog.ID.Hex())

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

// deadLetter 尽力转投；死信写入失败只记日志，不影响"跳过并提交"的决策。
func (m *MsgChatTransfer) deadLetter(ctx context.Context, pusher *svc.DeadLetterPusher, value string, cause error) {
	if err := pusher.Push(ctx, value); err != nil {
		m.Errorf("push dead letter failed err: %v cause: %v", err, cause)
	}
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

	chatLog.ReadUsers = []string{data.SendId}

	inserted, chatLog, err := m.svcCtx.ChatLogModel.InsertUnique(ctx, chatLog)
	if err != nil {
		return nil, false, err
	}
	// UpdateMsg 以 msgId 为幂等护栏（lastMsgCountedId 相同则不再 $inc），
	// 因此无论本次是新插入还是重试（此前 UpdateMsg 失败、位点未提交），
	// 都在这里补齐会话计数与最新消息指针，不会重复累计。
	if err := m.svcCtx.ConversationModel.UpdateMsg(ctx, chatLog); err != nil {
		return nil, inserted, err
	}
	return chatLog, inserted, nil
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
