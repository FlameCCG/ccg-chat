package main

import (
	"testing"
	"time"

	"easy-chat/ccg-chat/apps/user/rpc/internal/svc"
)

func TestStartRootTokenRenewalStops(t *testing.T) {
	stop := startRootTokenRenewal(&svc.ServiceContext{})
	stopped := make(chan struct{})
	go func() {
		stop()
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("root token renewal did not stop")
	}
}
