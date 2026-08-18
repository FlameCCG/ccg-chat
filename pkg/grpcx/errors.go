// Package grpcx 提供项目业务错误与标准 gRPC 状态之间的转换。
package grpcx

import (
	"context"
	"errors"
	"strconv"

	"easy-chat/ccg-chat/pkg/xerr"
	xerrors "github.com/zeromicro/x/errors"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const businessErrorDomain = "ccg-chat.business"

// ToStatusError 将业务错误转换为使用标准 canonical code 的 gRPC status。
// 稳定业务码通过 ErrorInfo detail 传递，避免把 100001 等业务码错误地强转为 gRPC code。
func ToStatusError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, context.Canceled.Error())
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, context.DeadlineExceeded.Error())
	}

	var codeMsg *xerrors.CodeMsg
	if errors.As(err, &codeMsg) && codeMsg != nil {
		businessCode := codeMsg.Code
		message := businessMessage(businessCode, codeMsg.Msg)
		grpcStatus := status.New(grpcCodeForBusinessCode(businessCode), message)
		withDetails, detailsErr := grpcStatus.WithDetails(&errdetails.ErrorInfo{
			Reason: strconv.Itoa(businessCode),
			Domain: businessErrorDomain,
		})
		if detailsErr == nil {
			grpcStatus = withDetails
		}
		return grpcStatus.Err()
	}

	if grpcStatus, ok := status.FromError(err); ok {
		return grpcStatus.Err()
	}
	return status.Error(codes.Internal, xerr.ErrMsg(xerr.ServerCommonError))
}

// BusinessErrorFromStatus 提取 ToStatusError 写入 gRPC detail 的业务码与安全消息。
func BusinessErrorFromStatus(err error) (code int, message string, ok bool) {
	grpcStatus, statusOK := status.FromError(err)
	if !statusOK || grpcStatus == nil {
		return 0, "", false
	}
	for _, detail := range grpcStatus.Details() {
		errorInfo, detailOK := detail.(*errdetails.ErrorInfo)
		if !detailOK || errorInfo.Domain != businessErrorDomain {
			continue
		}
		businessCode, parseErr := strconv.Atoi(errorInfo.Reason)
		if parseErr != nil || !knownBusinessCode(businessCode) {
			return 0, "", false
		}
		return businessCode, businessMessage(businessCode, grpcStatus.Message()), true
	}
	return 0, "", false
}

func grpcCodeForBusinessCode(code int) codes.Code {
	switch code {
	case xerr.RequestParamError:
		return codes.InvalidArgument
	case xerr.UnauthorizedError:
		return codes.Unauthenticated
	case xerr.ForbiddenError:
		return codes.PermissionDenied
	case xerr.NotFoundError:
		return codes.NotFound
	case xerr.ConflictError:
		return codes.Aborted
	case xerr.TooManyRequestsError:
		return codes.ResourceExhausted
	case xerr.DbError, xerr.ServerCommonError:
		return codes.Internal
	default:
		return codes.Internal
	}
}

func businessMessage(code int, message string) string {
	if code == xerr.DbError || code == xerr.ServerCommonError || !knownBusinessCode(code) {
		return xerr.ErrMsg(code)
	}
	if message != "" {
		return message
	}
	return xerr.ErrMsg(code)
}

func knownBusinessCode(code int) bool {
	switch code {
	case xerr.ServerCommonError,
		xerr.RequestParamError,
		xerr.DbError,
		xerr.UnauthorizedError,
		xerr.ForbiddenError,
		xerr.NotFoundError,
		xerr.ConflictError,
		xerr.TooManyRequestsError:
		return true
	default:
		return false
	}
}
