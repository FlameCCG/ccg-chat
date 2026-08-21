package immodels

import (
	"errors"
	"testing"

	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/imcontract"
)

func TestValidateChatCommand(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		command *imcontract.ChatCommand
		wantErr error
	}{
		{name: "valid", command: validChatCommand()},
		{name: "nil", wantErr: ErrInvalidChatCommand},
		{name: "missing client id", command: func() *imcontract.ChatCommand { c := validChatCommand(); c.ClientMsgID = ""; return c }(), wantErr: ErrInvalidChatCommand},
		{name: "content too large", command: func() *imcontract.ChatCommand {
			c := validChatCommand()
			c.Content = string(make([]byte, maxMessageContentBytes+1))
			return c
		}(), wantErr: ErrInvalidChatCommand},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			err := validateChatCommand(test.command)
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("validateChatCommand() error = %v, want %v", err, test.wantErr)
			}
		})
	}
}

func TestChatCommandPayloadHashIgnoresRetryTimestamp(t *testing.T) {
	t.Parallel()

	first := validChatCommand()
	second := *first
	second.SendTime++
	if chatCommandPayloadHash(first) != chatCommandPayloadHash(&second) {
		t.Fatal("retry timestamp changed payload hash")
	}
	second.Content = "different"
	if chatCommandPayloadHash(first) == chatCommandPayloadHash(&second) {
		t.Fatal("different content produced equal payload hash")
	}
}

func validChatCommand() *imcontract.ChatCommand {
	return &imcontract.ChatCommand{
		ConversationID: "group-1",
		ChatType:       constants.GroupChatType,
		SendID:         "user-1",
		RecvID:         "group-1",
		ClientMsgID:    "client-1",
		MessageType:    constants.TextMType,
		Content:        "hello",
		SendTime:       1,
	}
}
