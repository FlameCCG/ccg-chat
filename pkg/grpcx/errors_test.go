package grpcx

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"easy-chat/ccg-chat/pkg/xerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBusinessErrorRoundTrip(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		wantGRPC codes.Code
		wantCode int
		wantMsg  string
	}{
		{name: "parameter", err: xerr.NewParamErr("名称不能为空"), wantGRPC: codes.InvalidArgument, wantCode: xerr.RequestParamError, wantMsg: "名称不能为空"},
		{name: "unauthorized", err: xerr.NewUnauthorizedErr(""), wantGRPC: codes.Unauthenticated, wantCode: xerr.UnauthorizedError, wantMsg: xerr.ErrMsg(xerr.UnauthorizedError)},
		{name: "forbidden", err: xerr.NewForbiddenErr(""), wantGRPC: codes.PermissionDenied, wantCode: xerr.ForbiddenError, wantMsg: xerr.ErrMsg(xerr.ForbiddenError)},
		{name: "not found", err: xerr.NewNotFoundErr("群不存在"), wantGRPC: codes.NotFound, wantCode: xerr.NotFoundError, wantMsg: "群不存在"},
		{name: "conflict", err: xerr.NewConflictErr("状态冲突"), wantGRPC: codes.Aborted, wantCode: xerr.ConflictError, wantMsg: "状态冲突"},
		{name: "rate limit", err: xerr.NewTooManyRequestsErr(""), wantGRPC: codes.ResourceExhausted, wantCode: xerr.TooManyRequestsError, wantMsg: xerr.ErrMsg(xerr.TooManyRequestsError)},
		{name: "database redacted", err: fmt.Errorf("query users: %w", xerr.NewDBErr()), wantGRPC: codes.Internal, wantCode: xerr.DbError, wantMsg: xerr.ErrMsg(xerr.DbError)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			converted := ToStatusError(test.err)
			if got := status.Code(converted); got != test.wantGRPC {
				t.Fatalf("status code = %s, want %s", got, test.wantGRPC)
			}
			code, message, ok := BusinessErrorFromStatus(converted)
			if !ok {
				t.Fatal("BusinessErrorFromStatus() did not find details")
			}
			if code != test.wantCode || message != test.wantMsg {
				t.Fatalf("business error = (%d, %q), want (%d, %q)", code, message, test.wantCode, test.wantMsg)
			}
		})
	}
}

func TestToStatusErrorCanonicalErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{name: "canceled", err: context.Canceled, want: codes.Canceled},
		{name: "deadline", err: context.DeadlineExceeded, want: codes.DeadlineExceeded},
		{name: "existing status", err: status.Error(codes.NotFound, "missing"), want: codes.NotFound},
		{name: "raw", err: errors.New("database password leaked"), want: codes.Internal},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			converted := ToStatusError(test.err)
			if got := status.Code(converted); got != test.want {
				t.Fatalf("status code = %s, want %s", got, test.want)
			}
		})
	}
}
