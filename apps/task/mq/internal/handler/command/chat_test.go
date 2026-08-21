package command

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"ccg-chat/apps/im/immodels"
	"ccg-chat/apps/social/rpc/social"
	"ccg-chat/apps/social/rpc/socialclient"
	"ccg-chat/apps/task/mq/internal/svc"
	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/imcontract"
	"ccg-chat/pkg/kafkax"
	"github.com/segmentio/kafka-go"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeMessageStore struct {
	immodels.MessageStore
	persistFunc func(ctx context.Context, command *imcontract.ChatCommand) (*immodels.PersistMessageResult, error)
	advanceFunc func(ctx context.Context, command *imcontract.ReadCommand) (*immodels.AdvanceReadResult, error)
}

func (f *fakeMessageStore) PersistMessage(ctx context.Context, command *imcontract.ChatCommand) (*immodels.PersistMessageResult, error) {
	if f.persistFunc != nil {
		return f.persistFunc(ctx, command)
	}
	return &immodels.PersistMessageResult{
		ChatLog: &immodels.ChatLog{
			ID:             primitive.NewObjectID(),
			ConversationId: command.ConversationID,
			SendId:         command.SendID,
			RecvId:         command.RecvID,
			Seq:            1,
			MsgType:        command.MessageType,
			MsgContent:     command.Content,
			SendTime:       command.SendTime,
			ClientMsgId:    command.ClientMsgID,
		},
		EventID:       "event-1",
		MemberVersion: 1,
	}, nil
}

func (f *fakeMessageStore) AdvanceReadCursor(ctx context.Context, command *imcontract.ReadCommand) (*immodels.AdvanceReadResult, error) {
	if f.advanceFunc != nil {
		return f.advanceFunc(ctx, command)
	}
	return &immodels.AdvanceReadResult{
		LastReadSeq: command.LastReadSeq,
		Advanced:    true,
		EventID:     "read-event-1",
	}, nil
}

type fakeDeliveryPublisher struct {
	published  []imcontract.DeliveryEvent
	readEvents []imcontract.ReadCursorAdvanced
	err        error
}

func (f *fakeDeliveryPublisher) PublishJSON(_ context.Context, _ string, value any, _ ...kafka.Header) error {
	if f.err != nil {
		return f.err
	}
	switch v := value.(type) {
	case imcontract.DeliveryEvent:
		f.published = append(f.published, v)
	case imcontract.ReadCursorAdvanced:
		f.readEvents = append(f.readEvents, v)
	}
	return nil
}

type fakeSocialClient struct {
	socialclient.Social
	isMember      bool
	memberVersion int64
	memberCount   int64
	err           error
}

func (f *fakeSocialClient) CheckGroupMember(_ context.Context, _ *social.CheckGroupMemberReq, _ ...grpc.CallOption) (*social.CheckGroupMemberResp, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &social.CheckGroupMemberResp{IsMember: f.isMember, MemberVersion: f.memberVersion}, nil
}

func (f *fakeSocialClient) GetGroupMemberVersion(_ context.Context, _ *social.GetGroupMemberVersionReq, _ ...grpc.CallOption) (*social.GetGroupMemberVersionResp, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &social.GetGroupMemberVersionResp{MemberVersion: f.memberVersion, MemberCount: f.memberCount}, nil
}

func TestChatHandleSuccessAndSyncPublish(t *testing.T) {
	t.Parallel()

	publisher := &fakeDeliveryPublisher{}
	store := &fakeMessageStore{}
	socialCli := &fakeSocialClient{isMember: true, memberVersion: 2}

	svcCtx := &svc.ServiceContext{
		MessageStore:     store,
		DeliveryProducer: publisher,
		Social:           socialCli,
	}

	chatHandler := NewChat(svcCtx)
	cmd := imcontract.ChatCommand{
		ConversationID: "group-1",
		ChatType:       constants.GroupChatType,
		SendID:         "user-1",
		RecvID:         "group-1",
		ClientMsgID:    "client-msg-1",
		MessageType:    constants.TextMType,
		Content:        "hello world",
		SendTime:       time.Now().UnixNano(),
	}
	raw, _ := json.Marshal(cmd)

	err := chatHandler.Handle(context.Background(), kafkax.Record{Key: []byte("group-1"), Value: raw})
	if err != nil {
		t.Fatalf("expected nil error, got: %v", err)
	}
	if len(publisher.published) != 1 {
		t.Fatalf("expected 1 published delivery event, got: %d", len(publisher.published))
	}
	event := publisher.published[0]
	if event.ConversationID != "group-1" || event.SendID != "user-1" || event.Content != "hello world" {
		t.Fatalf("unexpected delivery event content: %#v", event)
	}
}

func TestChatHandlePublishFailureReturnsTransientError(t *testing.T) {
	t.Parallel()

	publisher := &fakeDeliveryPublisher{err: errors.New("kafka broker down")}
	store := &fakeMessageStore{}
	socialCli := &fakeSocialClient{isMember: true, memberVersion: 1}

	svcCtx := &svc.ServiceContext{
		MessageStore:     store,
		DeliveryProducer: publisher,
		Social:           socialCli,
	}

	chatHandler := NewChat(svcCtx)
	cmd := imcontract.ChatCommand{
		ConversationID: "group-1",
		ChatType:       constants.GroupChatType,
		SendID:         "user-1",
		RecvID:         "group-1",
		ClientMsgID:    "msg-1",
		MessageType:    constants.TextMType,
		Content:        "hello",
	}
	raw, _ := json.Marshal(cmd)

	err := chatHandler.Handle(context.Background(), kafkax.Record{Key: []byte("group-1"), Value: raw})
	if err == nil || kafkax.IsPermanent(err) {
		t.Fatalf("expected transient error when kafka delivery publish fails, got: %v", err)
	}
}

func TestChatHandlePayloadConflictIsPermanent(t *testing.T) {
	t.Parallel()

	store := &fakeMessageStore{
		persistFunc: func(ctx context.Context, command *imcontract.ChatCommand) (*immodels.PersistMessageResult, error) {
			return nil, immodels.ErrClientMessageConflict
		},
	}
	socialCli := &fakeSocialClient{isMember: true, memberVersion: 1}
	svcCtx := &svc.ServiceContext{
		MessageStore: store,
		Social:       socialCli,
	}
	chatHandler := NewChat(svcCtx)
	cmd := imcontract.ChatCommand{
		ConversationID: "single-1",
		ChatType:       constants.SingleChatType,
		SendID:         "user-1",
		RecvID:         "user-2",
		ClientMsgID:    "msg-1",
		MessageType:    constants.TextMType,
		Content:        "hello",
	}
	raw, _ := json.Marshal(cmd)
	err := chatHandler.Handle(context.Background(), kafkax.Record{Key: []byte("single-1"), Value: raw})
	if !kafkax.IsPermanent(err) {
		t.Fatalf("expected permanent error on payload conflict, got: %v", err)
	}
}

func TestChatHandleNotGroupMemberIsPermanent(t *testing.T) {
	t.Parallel()

	socialCli := &fakeSocialClient{isMember: false}
	svcCtx := &svc.ServiceContext{
		Social: socialCli,
	}
	chatHandler := NewChat(svcCtx)
	cmd := imcontract.ChatCommand{
		ConversationID: "group-1",
		ChatType:       constants.GroupChatType,
		SendID:         "user-1",
		RecvID:         "group-1",
		ClientMsgID:    "msg-1",
		MessageType:    constants.TextMType,
		Content:        "hello",
	}
	raw, _ := json.Marshal(cmd)
	err := chatHandler.Handle(context.Background(), kafkax.Record{Key: []byte("group-1"), Value: raw})
	if !kafkax.IsPermanent(err) {
		t.Fatalf("expected permanent error when sender not a group member, got: %v", err)
	}
}

func TestChatHandleTransientSocialErrorIsNotPermanent(t *testing.T) {
	t.Parallel()

	socialCli := &fakeSocialClient{err: status.Error(codes.Unavailable, "service down")}
	svcCtx := &svc.ServiceContext{
		Social: socialCli,
	}
	chatHandler := NewChat(svcCtx)
	cmd := imcontract.ChatCommand{
		ConversationID: "group-1",
		ChatType:       constants.GroupChatType,
		SendID:         "user-1",
		RecvID:         "group-1",
		ClientMsgID:    "msg-1",
		MessageType:    constants.TextMType,
		Content:        "hello",
	}
	raw, _ := json.Marshal(cmd)
	err := chatHandler.Handle(context.Background(), kafkax.Record{Key: []byte("group-1"), Value: raw})
	if err == nil || kafkax.IsPermanent(err) {
		t.Fatalf("expected transient error on social unavailable, got: %v", err)
	}
}
