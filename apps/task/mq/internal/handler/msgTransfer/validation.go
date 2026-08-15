package msgTransfer

import (
	"errors"

	"easy-chat/ccg-chat/apps/task/mq/mq"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/wuid"
)

func validateChatMessage(data *mq.MsgChatTransfer) error {
	if data.SendId == "" || data.ConversationId == "" {
		return errors.New("sendId and conversationId are required")
	}
	switch data.ChatType {
	case constants.SingleChatType:
		if data.RecvId == "" || data.SendId == data.RecvId {
			return errors.New("invalid single chat receiver")
		}
		if data.ConversationId != wuid.CombineId(data.SendId, data.RecvId) {
			return errors.New("single chat conversationId does not match sender/receiver")
		}
		return nil
	case constants.GroupChatType:
		if data.RecvId != data.ConversationId || data.RecvId == "" {
			return errors.New("group conversationId does not match group id")
		}
		return nil
	default:
		return errors.New("invalid chat type")
	}
}

func validateMarkReadMessage(data *mq.MsgMarkRead) error {
	if data.SendId == "" || data.ConversationId == "" || len(data.MsgIds) == 0 {
		return errors.New("sendId, conversationId and msgIds are required")
	}
	switch data.ChatType {
	case constants.SingleChatType:
		if data.RecvId == "" {
			return errors.New("single chat recvId is required")
		}
		if data.ConversationId != wuid.CombineId(data.SendId, data.RecvId) {
			return errors.New("single chat conversationId does not match sender/receiver")
		}
		return nil
	case constants.GroupChatType:
		if data.RecvId == "" {
			data.RecvId = data.ConversationId
		}
		if data.RecvId != data.ConversationId || data.RecvId == "" {
			return errors.New("group conversationId does not match group id")
		}
		return nil
	default:
		return errors.New("invalid chat type")
	}
}
