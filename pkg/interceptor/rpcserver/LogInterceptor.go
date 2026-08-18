// Package rpcserver 提供面向入站 gRPC 请求的日志、错误转换和并发保护拦截器。
package rpcserver

import (
	"context"

	"easy-chat/ccg-chat/pkg/grpcx"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// LogInterceptor 将项目业务错误转换为标准 gRPC status，并记录需要运维介入的系统错误。
//
// 业务错误码通过 status detail 传递，不会被强转成超出 canonical 范围的 gRPC code。
func LogInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any,
	err error) {
	resp, err = handler(ctx, req)
	if err == nil {
		return resp, nil
	}

	err = grpcx.ToStatusError(err)
	switch status.Code(err) {
	case codes.Internal, codes.Unknown, codes.DataLoss, codes.Unavailable:
		logx.WithContext(ctx).Errorf(
			"rpc server error method=%s code=%s err=%v",
			info.FullMethod,
			status.Code(err),
			err,
		)
	}
	return resp, err
}
