package command

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"ccg-chat/apps/im/immodels"
	"ccg-chat/apps/social/rpc/socialclient"
	"ccg-chat/apps/task/mq/internal/svc"
	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/imcontract"
	"ccg-chat/pkg/kafkax"
)

type Read struct {
	svcCtx *svc.ServiceContext
}

func NewRead(svcCtx *svc.ServiceContext) *Read {
	return &Read{svcCtx: svcCtx}
}

func (h *Read) Handle(ctx context.Context, record kafkax.Record) error {
	var command imcontract.ReadCommand
	if err := json.Unmarshal(record.Value, &command); err != nil {
		return kafkax.Permanent(fmt.Errorf("decoding read command: %w", err))
	}
	if string(record.Key) != command.ConversationID+":"+command.UserID {
		return kafkax.Permanent(errors.New("read command key does not match conversationId:userId"))
	}
	emitEvent := command.ChatType == constants.SingleChatType
	if command.ChatType == constants.GroupChatType {
		checkCtx, cancel := context.WithTimeout(ctx, socialTimeout)
		membership, err := h.svcCtx.Social.CheckGroupMember(checkCtx, &socialclient.CheckGroupMemberReq{
			GroupId: command.ConversationID, UserId: command.UserID,
		})
		cancel()
		if err != nil {
			return classifySocialError(err)
		}
		if !membership.GetIsMember() {
			return kafkax.Permanent(errors.New("reader is not a group member"))
		}
		stateCtx, stateCancel := context.WithTimeout(ctx, socialTimeout)
		state, err := h.svcCtx.Social.GetGroupMemberVersion(stateCtx, &socialclient.GetGroupMemberVersionReq{
			GroupId: command.ConversationID,
		})
		stateCancel()
		if err != nil {
			return classifySocialError(err)
		}
		emitEvent = state.GetMemberCount() <= 100
	}

	result, err := h.svcCtx.MessageStore.AdvanceReadCursor(ctx, &command)
	if err != nil {
		if errors.Is(err, immodels.ErrInvalidReadCursor) || errors.Is(err, immodels.ErrReadCursorAhead) ||
			errors.Is(err, immodels.ErrConversationAccess) {
			return kafkax.Permanent(err)
		}
		return err
	}

	if emitEvent && result.Advanced {
		event := imcontract.ReadCursorAdvanced{
			EventID:        result.EventID,
			ConversationID: command.ConversationID,
			UserID:         command.UserID,
			LastReadSeq:    result.LastReadSeq,
			ChatType:       command.ChatType,
		}
		if err := h.svcCtx.DeliveryProducer.PublishJSON(ctx, command.ConversationID, event); err != nil {
			return fmt.Errorf("publishing read cursor delivery event: %w", err)
		}
	}

	return nil
}
