package mqclient

import (
	"context"
	"errors"
	"testing"
	"time"

	"easy-chat/ccg-chat/apps/task/mq/mq"
)

type fakePusher struct {
	called   chan context.Context
	blockErr chan error
}

func (f *fakePusher) Push(ctx context.Context, _ string) error {
	select {
	case f.called <- ctx:
	default:
	}
	if f.blockErr != nil {
		select {
		case err := <-f.blockErr:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func TestMsgChatTransferPushPropagatesUpstreamCancel(t *testing.T) {
	pusher := &fakePusher{
		called:   make(chan context.Context, 1),
		blockErr: make(chan error),
	}
	client := &msgChatTransferClient{pusher: pusher, timeout: 5 * time.Second}

	parent, cancel := context.WithCancel(context.Background())
	cancel() // upstream is already canceled before Push is called.

	err := client.Push(parent, &mq.MsgChatTransfer{SendId: "u1"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Push error = %v, want context.Canceled", err)
	}

	select {
	case ctx := <-pusher.called:
		if err := ctx.Err(); !errors.Is(err, context.Canceled) {
			t.Fatalf("pusher ctx err = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("pusher was not called")
	}
}

func TestMsgChatTransferPushAppliesTimeout(t *testing.T) {
	pusher := &fakePusher{
		called:   make(chan context.Context, 1),
		blockErr: make(chan error),
	}
	client := &msgChatTransferClient{pusher: pusher, timeout: 20 * time.Millisecond}

	start := time.Now()
	err := client.Push(context.Background(), &mq.MsgChatTransfer{SendId: "u1"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Push error = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("timeout took too long: %v", elapsed)
	}
}
