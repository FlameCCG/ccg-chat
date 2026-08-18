package rpcserver

import (
	"context"
	"errors"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/syncx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NewConcurrencyLimitInterceptor 创建限制同时执行请求数的一元 gRPC 服务端拦截器。
// 配额耗尽时请求不会排队，而是立即返回 ResourceExhausted，避免超时堆积和重试风暴。
func NewConcurrencyLimitInterceptor(maxConcurrent int) (grpc.UnaryServerInterceptor, error) {
	if maxConcurrent <= 0 {
		return nil, errors.New("rpc max concurrent requests must be positive")
	}

	limit := syncx.NewLimit(maxConcurrent)
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		if !limit.TryBorrow() {
			return nil, status.Error(codes.ResourceExhausted, "rpc concurrency limit exceeded")
		}
		defer func() {
			if err := limit.Return(); err != nil {
				logx.WithContext(ctx).Errorf("return rpc concurrency slot method=%s: %v", info.FullMethod, err)
			}
		}()

		return handler(ctx, req)
	}, nil
}
