package resultx

import (
	"context"
	"easy-chat/ccg-chat/pkg/xerr"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/status"
	"net/http"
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

func ErrHandler(name string) func(ctx context.Context, err error) (int, any) {
	return func(ctx context.Context, err error) (int, any) {
		errcode := xerr.ServerCommonError
		logx.WithContext(ctx).Errorf("【%s】 err %+v", name, err)
		if gstatus, ok := status.FromError(err); ok {
			errcode = int(gstatus.Code())
			errmsg := gstatus.Message()
			return http.StatusBadRequest, Fail(errcode, errmsg)
		}
		return http.StatusBadRequest, Fail(errcode, err.Error())
	}
}
