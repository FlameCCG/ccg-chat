package resultx

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	"easy-chat/ccg-chat/pkg/grpcx"
	"easy-chat/ccg-chat/pkg/xerr"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestErrHandlerBusinessCodeMapping(t *testing.T) {
	tests := []struct {
		name string
		err  error
		http int
		code int
	}{
		{"param", xerr.NewParamErr("bad"), http.StatusBadRequest, xerr.RequestParamError},
		{"unauthorized", xerr.NewUnauthorizedErr(""), http.StatusUnauthorized, xerr.UnauthorizedError},
		{"forbidden", xerr.NewForbiddenErr(""), http.StatusForbidden, xerr.ForbiddenError},
		{"notfound", xerr.NewNotFoundErr(""), http.StatusNotFound, xerr.NotFoundError},
		{"conflict", xerr.NewConflictErr(""), http.StatusConflict, xerr.ConflictError},
		{"too-many", xerr.NewTooManyRequestsErr(""), http.StatusTooManyRequests, xerr.TooManyRequestsError},
		{"db", xerr.NewDBErr(), http.StatusInternalServerError, xerr.DbError},
	}
	handler := ErrHandler("test")
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotHTTP, body := handler(context.Background(), tt.err)
			resp, ok := body.(*Response)
			if !ok {
				t.Fatalf("body type %T", body)
			}
			if gotHTTP != tt.http || resp.Code != tt.code {
				t.Fatalf("got http=%d code=%d, want http=%d code=%d", gotHTTP, resp.Code, tt.http, tt.code)
			}
		})
	}
}

func TestErrHandlerRestoresBusinessCodeFromGRPCDetails(t *testing.T) {
	err := grpcx.ToStatusError(xerr.NewNotFoundErr("群不存在"))
	httpStatus, body := ErrHandler("test")(context.Background(), err)
	response := body.(*Response)

	if httpStatus != http.StatusNotFound {
		t.Fatalf("http status = %d, want %d", httpStatus, http.StatusNotFound)
	}
	if response.Code != xerr.NotFoundError || response.Msg != "群不存在" {
		t.Fatalf("response = (%d, %q), want (%d, %q)", response.Code, response.Msg, xerr.NotFoundError, "群不存在")
	}
}

func TestErrHandlerNeverLeaksGRPCMessageOrRawError(t *testing.T) {
	secret := "mysql://root:password@db/schema?secret=1"
	tests := []struct {
		name string
		err  error
		http int
	}{
		{"grpc-permission", status.Error(codes.PermissionDenied, secret), http.StatusForbidden},
		{"grpc-notfound", status.Error(codes.NotFound, secret), http.StatusNotFound},
		{"raw-error", errors.New(secret), http.StatusInternalServerError},
	}
	handler := ErrHandler("test")
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotHTTP, body := handler(context.Background(), tt.err)
			resp := body.(*Response)
			if gotHTTP != tt.http {
				t.Fatalf("http=%d, want %d", gotHTTP, tt.http)
			}
			if strings.Contains(resp.Msg, secret) || strings.Contains(resp.Msg, "password") {
				t.Fatalf("response leaked internal error: %s", resp.Msg)
			}
			if resp.Msg == "" {
				t.Fatal("response message is empty")
			}
		})
	}
}

func BenchmarkErrHandlerClassify(b *testing.B) {
	err := status.Error(codes.Internal, "secret sql detail")
	for i := 0; i < b.N; i++ {
		_, _, _ = classify(err)
	}
}
