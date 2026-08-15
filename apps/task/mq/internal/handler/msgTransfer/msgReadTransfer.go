package msgTransfer

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"easy-chat/ccg-chat/apps/im/immodels"
	"easy-chat/ccg-chat/apps/im/ws/ws"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/apps/task/mq/internal/svc"
	"easy-chat/ccg-chat/apps/task/mq/mq"
	"easy-chat/ccg-chat/pkg/constants"
	"github.com/zeromicro/go-queue/kq"
	"github.com/zeromicro/go-zero/core/stores/cache"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

const (
	GroupMsgReadHandlerAtTransfer      = iota // 默认不开启合并消息的处理
	GroupMsgReadHandlerDelayAtTransfer = iota

	defaultMsgReadPushQueueSize = 256
)

var (
	GroupMsgReadRecordsMaxCount  = 10
	GroupMsgReadRecordsDelayTime = time.Second
)

type MsgReadTransfer struct {
	*baseMsgTransfer
	cache.Cache
	mu        sync.Mutex
	groupMsgs map[string]*groupMsgRead
	push      chan *ws.Push
}

func NewMsgReadTransfer(svc *svc.ServiceContext) kq.ConsumeHandler {
	m := &MsgReadTransfer{
		baseMsgTransfer: NewBaseMsgTransfer(svc),
		mu:              sync.Mutex{},
		groupMsgs:       make(map[string]*groupMsgRead, 1),
		push:            make(chan *ws.Push, defaultMsgReadPushQueueSize),
	}
	if svc.Config.MsgReadHandler.GroupMsgReadHandler > GroupMsgReadHandlerAtTransfer {
		if svc.Config.MsgReadHandler.GroupMsgReadRecordsMaxCount > 0 {
			GroupMsgReadRecordsMaxCount = svc.Config.MsgReadHandler.GroupMsgReadRecordsMaxCount
		}
		if svc.Config.MsgReadHandler.GroupMsgReadRecordsDelayTime > 0 {
			GroupMsgReadRecordsDelayTime = time.Duration(svc.Config.MsgReadHandler.GroupMsgReadRecordsDelayTime) * time.Second
		}
	}
	go m.transfer()
	return m
}

func (m *MsgReadTransfer) Consume(ctx context.Context, key, value string) error {
	var data mq.MsgMarkRead
	if err := json.Unmarshal([]byte(value), &data); err != nil {
		return err
	}
	if err := m.validate(ctx, &data); err != nil {
		m.Errorf("mark read validation failed err: %v", err)
		return err
	}
	readRecords, err := m.UpdateChatLogRead(ctx, &data)
	if err != nil {
		return err
	}
	push := &ws.Push{
		ConversationId: data.ConversationId,
		ChatType:       data.ChatType,
		SendId:         data.SendId,
		RecvId:         data.RecvId,
		ContentType:    constants.ContentMarkRead,
		ReadRecords:    readRecords,
	}
	switch data.ChatType {
	case constants.SingleChatType:
		if err := m.enqueuePush(push); err != nil {
			return err
		}
		return nil
	case constants.GroupChatType:
		if m.svcCtx.Config.MsgReadHandler.GroupMsgReadHandler == GroupMsgReadHandlerAtTransfer {
			if err := m.enqueuePush(push); err != nil {
				return err
			}
			return nil
		}
		m.mu.Lock()
		push.SendId = ""
		g, ok := m.groupMsgs[push.ConversationId]
		if ok {
			g.margePush(push)
			m.mu.Unlock()
			return nil
		}
		g = newGroupMsgRead(push, m.push)
		m.groupMsgs[push.ConversationId] = g
		m.mu.Unlock()
		return nil
	default:
		return errors.New("invalid chat type")
	}
}

func (m *MsgReadTransfer) enqueuePush(push *ws.Push) error {
	select {
	case m.push <- push:
		return nil
	default:
		return errors.New("msg read push queue full")
	}
}

func (m *MsgReadTransfer) transfer() {
	for push := range m.push {
		if push.RecvId != "" || len(push.RecvIds) > 0 {
			if err := m.Transfer(context.Background(), push); err != nil {
				m.Errorf("MsgReadTransfer transfer error: %v", err)
			}
		}
		if push.ChatType == constants.SingleChatType ||
			m.svcCtx.Config.MsgReadHandler.GroupMsgReadHandler == GroupMsgReadHandlerAtTransfer {
			continue
		}
		m.mu.Lock()
		g, ok := m.groupMsgs[push.ConversationId]
		if ok && g.IsIdle() {
			g.clear()
			delete(m.groupMsgs, push.ConversationId)
		}
		m.mu.Unlock()
	}
}

func (m *MsgReadTransfer) validate(ctx context.Context, data *mq.MsgMarkRead) error {
	if err := validateMarkReadMessage(data); err != nil {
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
	return errors.New("reader is not a group member")
}

func (m *MsgReadTransfer) UpdateChatLogRead(ctx context.Context, data *mq.MsgMarkRead) (map[string]string, error) {
	chatLogs, err := m.svcCtx.ChatLogModel.ListByMsgIds(ctx, data.MsgIds)
	if err != nil {
		return nil, err
	}
	if len(chatLogs) == 0 {
		return nil, errors.New("no readable messages found")
	}

	ids := make([]primitive.ObjectID, 0, len(chatLogs))
	res := make(map[string]string, len(chatLogs))
	for _, chatLog := range chatLogs {
		if chatLog.ConversationId != data.ConversationId || chatLog.ChatType != data.ChatType {
			return nil, errors.New("msgId does not belong to the target conversation")
		}
		ids = append(ids, chatLog.ID)
		res[chatLog.ID.Hex()] = encodeReadRecords(chatLog, data.SendId)
	}

	switch data.ChatType {
	case constants.GroupChatType:
		// One atomic $addToSet command covers every message id: concurrent
		// readers update disjoint set members without overwriting one another.
		return res, m.svcCtx.ChatLogModel.UpdateMakeRead(ctx, ids, nil, data.SendId)
	case constants.SingleChatType:
		return res, m.svcCtx.ChatLogModel.UpdateMakeRead(ctx, ids, []byte{1}, "")
	default:
		return nil, errors.New("invalid chat type")
	}
}

func encodeReadRecords(chatLog *immodels.ChatLog, reader string) string {
	if chatLog.ChatType == constants.GroupChatType {
		users := append([]string(nil), chatLog.ReadUsers...)
		found := false
		for _, u := range users {
			if u == reader {
				found = true
				break
			}
		}
		if !found {
			users = append(users, reader)
		}
		data, err := json.Marshal(users)
		if err == nil {
			return base64.StdEncoding.EncodeToString(data)
		}
		return base64.StdEncoding.EncodeToString(chatLog.ReadRecords)
	}
	return base64.StdEncoding.EncodeToString([]byte{1})
}
