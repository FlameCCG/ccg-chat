package command

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"ccg-chat/apps/im/immodels"
	"ccg-chat/apps/social/rpc/socialclient"
	"ccg-chat/apps/task/mq/internal/svc"
	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/imcontract"
	"ccg-chat/pkg/kafkax"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const socialTimeout = 5 * time.Second

type memberCacheEntry struct {
	isMember      bool
	memberVersion int64
	expireAt      int64
}

type Chat struct {
	svcCtx      *svc.ServiceContext
	memberCache sync.Map
}

func NewChat(svcCtx *svc.ServiceContext) *Chat {
	return &Chat{svcCtx: svcCtx}
}

func (h *Chat) Handle(ctx context.Context, record kafkax.Record) error {
	var command imcontract.ChatCommand
	if err := json.Unmarshal(record.Value, &command); err != nil {
		return kafkax.Permanent(fmt.Errorf("decoding chat command: %w", err))
	}
	if string(record.Key) != command.ConversationID {
		return kafkax.Permanent(errors.New("chat command key does not match conversationId"))
	}
	if command.ChatType == constants.GroupChatType && command.MemberVersion <= 0 {
		cacheKey := command.ConversationID + ":" + command.SendID
		nowNano := time.Now().UnixNano()
		if val, ok := h.memberCache.Load(cacheKey); ok {
			entry := val.(memberCacheEntry)
			if nowNano < entry.expireAt {
				if !entry.isMember {
					return kafkax.Permanent(errors.New("sender is not a group member"))
				}
				command.MemberVersion = entry.memberVersion
			}
		}
		if command.MemberVersion <= 0 {
			checkCtx, cancel := context.WithTimeout(ctx, socialTimeout)
			membership, err := h.svcCtx.Social.CheckGroupMember(checkCtx, &socialclient.CheckGroupMemberReq{
				GroupId: command.ConversationID, UserId: command.SendID,
			})
			cancel()
			if err != nil {
				return classifySocialError(err)
			}
			h.memberCache.Store(cacheKey, memberCacheEntry{
				isMember:      membership.GetIsMember(),
				memberVersion: membership.GetMemberVersion(),
				expireAt:      nowNano + int64(30*time.Second),
			})
			if !membership.GetIsMember() {
				return kafkax.Permanent(errors.New("sender is not a group member"))
			}
			command.MemberVersion = membership.GetMemberVersion()
		}
	}

	result, err := h.svcCtx.MessageStore.PersistMessage(ctx, &command)
	if err != nil {
		if errors.Is(err, immodels.ErrInvalidChatCommand) || errors.Is(err, immodels.ErrClientMessageConflict) {
			return kafkax.Permanent(err)
		}
		return err
	}

	delivery := imcontract.DeliveryEvent{
		EventID:        result.EventID,
		MessageID:      result.ChatLog.ID.Hex(),
		ConversationID: result.ChatLog.ConversationId,
		Sequence:       result.ChatLog.Seq,
		ChatType:       result.ChatLog.ChatType,
		SendID:         result.ChatLog.SendId,
		RecvID:         result.ChatLog.RecvId,
		ClientMsgID:    result.ChatLog.ClientMsgId,
		MessageType:    result.ChatLog.MsgType,
		Content:        result.ChatLog.MsgContent,
		SendTime:       result.ChatLog.SendTime,
		MemberVersion:  result.MemberVersion,
	}

	pubErr := h.svcCtx.DeliveryProducer.PublishJSON(ctx, command.ConversationID, delivery)
	if pubErr != nil {
		return fmt.Errorf("publishing delivery event: %w", pubErr)
	}

	return nil
}

func classifySocialError(err error) error {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.NotFound, codes.PermissionDenied, codes.Unauthenticated:
		return kafkax.Permanent(err)
	default:
		return err
	}
}
