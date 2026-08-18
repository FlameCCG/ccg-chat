package resultx

import (
	"context"
	"errors"
	"net/http"

	"easy-chat/ccg-chat/pkg/grpcx"
	"easy-chat/ccg-chat/pkg/xerr"

	"github.com/zeromicro/go-zero/core/logx"
	xerrors "github.com/zeromicro/x/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Response struct {
	Code int         `json:"code"`
	Msg  string      `json:"msg"`
	Data interface{} `json:"data"`
}

func Success(data interface{}) *Response {
	return &Response{
		Code: 200,
		Msg:  "",
		Data: data,
	}
}

func Fail(code int, err string) *Response {
	return &Response{
		Code: code,
		Msg:  err,
		Data: nil,
	}
}

func OkHandler(_ context.Context, v interface{}) any {
	return Success(v)
}

// ErrHandler logs a classified error and returns a stable, non-leaking body.
// HTTP status is derived from the business xerr code or the canonical gRPC
// code; database errors, gRPC messages and err.Error() are never sent to the
// client.
func ErrHandler(name string) func(ctx context.Context, err error) (int, any) {
	return func(ctx context.Context, err error) (int, any) {
		httpStatus, businessCode, safeMsg := classify(err)
		logx.WithContext(ctx).Errorf("【%s】 code=%d http=%d msg=%s", name, businessCode, httpStatus, safeMsg)
		return httpStatus, Fail(businessCode, safeMsg)
	}
}

func classify(err error) (httpStatus, businessCode int, safeMsg string) {
	var codeMsg *xerrors.CodeMsg
	if errors.As(err, &codeMsg) && codeMsg != nil {
		businessCode = codeMsg.Code
		safeMsg = safeBusinessMessage(codeMsg.Code, codeMsg.Msg)
		httpStatus = httpStatusForBusinessCode(codeMsg.Code)
		return
	}

	if code, message, ok := grpcx.BusinessErrorFromStatus(err); ok {
		businessCode = code
		safeMsg = message
		httpStatus = httpStatusForBusinessCode(code)
		return
	}

	if gstatus, ok := status.FromError(err); ok && gstatus != nil {
		canonical := gstatus.Code()
		businessCode = int(canonical)
		httpStatus = httpStatusForGRPCCode(canonical)
		safeMsg = safeGRPCMessage(canonical)
		return
	}

	businessCode = xerr.ServerCommonError
	httpStatus = http.StatusInternalServerError
	safeMsg = xerr.ErrMsg(businessCode)
	return
}

func safeBusinessMessage(code int, msg string) string {
	if msg != "" {
		return msg
	}
	return xerr.ErrMsg(code)
}

func httpStatusForBusinessCode(code int) int {
	switch code {
	case xerr.RequestParamError:
		return http.StatusBadRequest
	case xerr.UnauthorizedError:
		return http.StatusUnauthorized
	case xerr.ForbiddenError:
		return http.StatusForbidden
	case xerr.NotFoundError:
		return http.StatusNotFound
	case xerr.ConflictError:
		return http.StatusConflict
	case xerr.TooManyRequestsError:
		return http.StatusTooManyRequests
	case xerr.DbError, xerr.ServerCommonError:
		return http.StatusInternalServerError
	default:
		return http.StatusInternalServerError
	}
}

func httpStatusForGRPCCode(code codes.Code) int {
	switch code {
	case codes.InvalidArgument:
		return http.StatusBadRequest
	case codes.Unauthenticated:
		return http.StatusUnauthorized
	case codes.PermissionDenied:
		return http.StatusForbidden
	case codes.NotFound:
		return http.StatusNotFound
	case codes.AlreadyExists, codes.Aborted:
		return http.StatusConflict
	case codes.ResourceExhausted:
		return http.StatusTooManyRequests
	case codes.Unavailable:
		return http.StatusServiceUnavailable
	case codes.DeadlineExceeded:
		return http.StatusGatewayTimeout
	case codes.Unimplemented:
		return http.StatusNotImplemented
	default:
		return http.StatusInternalServerError
	}
}

func safeGRPCMessage(code codes.Code) string {
	switch code {
	case codes.InvalidArgument:
		return xerr.ErrMsg(xerr.RequestParamError)
	case codes.Unauthenticated:
		return xerr.ErrMsg(xerr.UnauthorizedError)
	case codes.PermissionDenied:
		return xerr.ErrMsg(xerr.ForbiddenError)
	case codes.NotFound:
		return xerr.ErrMsg(xerr.NotFoundError)
	case codes.AlreadyExists, codes.Aborted:
		return xerr.ErrMsg(xerr.ConflictError)
	case codes.ResourceExhausted:
		return xerr.ErrMsg(xerr.TooManyRequestsError)
	case codes.Unavailable:
		return "服务暂不可用，请稍后重试"
	case codes.DeadlineExceeded:
		return "请求超时，请稍后重试"
	default:
		return xerr.ErrMsg(xerr.ServerCommonError)
	}
}
