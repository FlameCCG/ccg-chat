package rpcserver

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"easy-chat/ccg-chat/pkg/grpcx"
	"easy-chat/ccg-chat/pkg/xerr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLogInterceptorConvertsWrappedBusinessError(t *testing.T) {
	_, err := LogInterceptor(
		t.Context(),
		nil,
		&grpc.UnaryServerInfo{FullMethod: "/test.Service/Get"},
		func(context.Context, any) (any, error) {
			return nil, fmt.Errorf("lookup group: %w", xerr.NewNotFoundErr("群不存在"))
		},
	)
	if status.Code(err) != codes.NotFound {
		t.Fatalf("status code = %s, want %s", status.Code(err), codes.NotFound)
	}
	code, message, ok := grpcx.BusinessErrorFromStatus(err)
	if !ok || code != xerr.NotFoundError || message != "群不存在" {
		t.Fatalf("business error = (%d, %q, %t)", code, message, ok)
	}
}

func TestConcurrencyLimitInterceptor(t *testing.T) {
	interceptor, err := NewConcurrencyLimitInterceptor(1)
	if err != nil {
		t.Fatalf("NewConcurrencyLimitInterceptor() error = %v", err)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	var startedOnce sync.Once
	handler := func(context.Context, any) (any, error) {
		startedOnce.Do(func() { close(started) })
		<-release
		return "ok", nil
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Work"}

	firstDone := make(chan error, 1)
	go func() {
		_, callErr := interceptor(t.Context(), nil, info, handler)
		firstDone <- callErr
	}()
	<-started

	var secondCalled atomic.Bool
	_, secondErr := interceptor(t.Context(), nil, info, func(context.Context, any) (any, error) {
		secondCalled.Store(true)
		return nil, nil
	})
	if status.Code(secondErr) != codes.ResourceExhausted {
		t.Fatalf("second status = %s, want %s", status.Code(secondErr), codes.ResourceExhausted)
	}
	if secondCalled.Load() {
		t.Fatal("second handler executed after concurrency limit was exhausted")
	}

	close(release)
	if firstErr := <-firstDone; firstErr != nil {
		t.Fatalf("first call error = %v", firstErr)
	}
}

func TestConcurrencyLimitInterceptorRejectsInvalidLimit(t *testing.T) {
	for _, limit := range []int{-1, 0} {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			if _, err := NewConcurrencyLimitInterceptor(limit); err == nil {
				t.Fatal("NewConcurrencyLimitInterceptor() error = nil")
			}
		})
	}
}
