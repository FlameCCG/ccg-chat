package command

import (
	"context"
	"encoding/json"
	"testing"

	"ccg-chat/apps/task/mq/internal/svc"
	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/imcontract"
	"ccg-chat/pkg/kafkax"
)

func TestReadHandleSingleChatPublishesEvent(t *testing.T) {
	t.Parallel()

	publisher := &fakeDeliveryPublisher{}
	store := &fakeMessageStore{}
	svcCtx := &svc.ServiceContext{
		MessageStore:     store,
		DeliveryProducer: publisher,
	}

	readHandler := NewRead(svcCtx)
	cmd := imcontract.ReadCommand{
		ConversationID: "u1_u2",
		ChatType:       constants.SingleChatType,
		UserID:         "u1",
		LastReadSeq:    10,
	}
	raw, _ := json.Marshal(cmd)
	err := readHandler.Handle(context.Background(), kafkax.Record{Key: []byte("u1_u2:u1"), Value: raw})
	if err != nil {
		t.Fatalf("expected nil error, got: %v", err)
	}
	if len(publisher.readEvents) != 1 {
		t.Fatalf("expected 1 read cursor event for single chat, got: %d", len(publisher.readEvents))
	}
	if publisher.readEvents[0].LastReadSeq != 10 {
		t.Fatalf("expected lastReadSeq 10, got: %d", publisher.readEvents[0].LastReadSeq)
	}
}

func TestReadHandleSmallGroupPublishesEvent(t *testing.T) {
	t.Parallel()

	publisher := &fakeDeliveryPublisher{}
	store := &fakeMessageStore{}
	socialCli := &fakeSocialClient{isMember: true, memberCount: 50, memberVersion: 1}
	svcCtx := &svc.ServiceContext{
		MessageStore:     store,
		DeliveryProducer: publisher,
		Social:           socialCli,
	}

	readHandler := NewRead(svcCtx)
	cmd := imcontract.ReadCommand{
		ConversationID: "group-small",
		ChatType:       constants.GroupChatType,
		UserID:         "u1",
		LastReadSeq:    15,
	}
	raw, _ := json.Marshal(cmd)
	err := readHandler.Handle(context.Background(), kafkax.Record{Key: []byte("group-small:u1"), Value: raw})
	if err != nil {
		t.Fatalf("expected nil error, got: %v", err)
	}
	if len(publisher.readEvents) != 1 {
		t.Fatalf("expected 1 read cursor event for small group (50 members), got: %d", len(publisher.readEvents))
	}
}

func TestReadHandleLargeGroupDoesNotPublishEvent(t *testing.T) {
	t.Parallel()

	publisher := &fakeDeliveryPublisher{}
	store := &fakeMessageStore{}
	socialCli := &fakeSocialClient{isMember: true, memberCount: 5000, memberVersion: 1}
	svcCtx := &svc.ServiceContext{
		MessageStore:     store,
		DeliveryProducer: publisher,
		Social:           socialCli,
	}

	readHandler := NewRead(svcCtx)
	cmd := imcontract.ReadCommand{
		ConversationID: "group-large",
		ChatType:       constants.GroupChatType,
		UserID:         "u1",
		LastReadSeq:    100,
	}
	raw, _ := json.Marshal(cmd)
	err := readHandler.Handle(context.Background(), kafkax.Record{Key: []byte("group-large:u1"), Value: raw})
	if err != nil {
		t.Fatalf("expected nil error, got: %v", err)
	}
	if len(publisher.readEvents) != 0 {
		t.Fatalf("expected 0 read cursor events for large group (5000 members), got: %d", len(publisher.readEvents))
	}
}

func TestReadHandleNotMemberIsPermanent(t *testing.T) {
	t.Parallel()

	socialCli := &fakeSocialClient{isMember: false}
	svcCtx := &svc.ServiceContext{
		Social: socialCli,
	}
	readHandler := NewRead(svcCtx)
	cmd := imcontract.ReadCommand{
		ConversationID: "group-1",
		ChatType:       constants.GroupChatType,
		UserID:         "user-1",
		LastReadSeq:    10,
	}
	raw, _ := json.Marshal(cmd)
	err := readHandler.Handle(context.Background(), kafkax.Record{Key: []byte("group-1:user-1"), Value: raw})
	if !kafkax.IsPermanent(err) {
		t.Fatalf("expected permanent error when reader not a group member, got: %v", err)
	}
}

func TestReadHandleKeyMismatchIsPermanent(t *testing.T) {
	t.Parallel()

	svcCtx := &svc.ServiceContext{}
	readHandler := NewRead(svcCtx)
	cmd := imcontract.ReadCommand{
		ConversationID: "group-1",
		ChatType:       constants.GroupChatType,
		UserID:         "user-1",
		LastReadSeq:    10,
	}
	raw, _ := json.Marshal(cmd)
	err := readHandler.Handle(context.Background(), kafkax.Record{Key: []byte("wrong-key"), Value: raw})
	if !kafkax.IsPermanent(err) {
		t.Fatalf("expected permanent error on key mismatch, got: %v", err)
	}
}
