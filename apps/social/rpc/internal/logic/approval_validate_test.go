package logic

import (
	"database/sql"
	"testing"

	"easy-chat/ccg-chat/apps/social/rpc/social"
	"easy-chat/ccg-chat/apps/social/socialmodels"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/xerr"
)

func nullResult(v constants.HandlerResult) sql.NullInt64 {
	return sql.NullInt64{Int64: int64(v), Valid: true}
}

func TestValidateFriendHandleRequest(t *testing.T) {
	req := &socialmodels.FriendRequests{
		Id:           1,
		UserId:       "u1",
		ReqUid:       "u2",
		HandleResult: nullResult(constants.NoHandlerResult),
	}
	tests := []struct {
		name string
		in   *social.FriendPutInHandleReq
		req  *socialmodels.FriendRequests
		code int
	}{
		{"valid pass", &social.FriendPutInHandleReq{UserId: "u1", HandleResult: int32(constants.PassHandlerResult)}, req, 0},
		{"empty operator", &social.FriendPutInHandleReq{HandleResult: int32(constants.PassHandlerResult)}, req, xerr.UnauthorizedError},
		{"other user", &social.FriendPutInHandleReq{UserId: "u9", HandleResult: int32(constants.PassHandlerResult)}, req, xerr.ForbiddenError},
		{"invalid result", &social.FriendPutInHandleReq{UserId: "u1", HandleResult: 99}, req, xerr.RequestParamError},
		{"already passed", &social.FriendPutInHandleReq{UserId: "u1", HandleResult: int32(constants.PassHandlerResult)},
			&socialmodels.FriendRequests{UserId: "u1", HandleResult: nullResult(constants.PassHandlerResult)}, xerr.ConflictError},
		{"already refused", &social.FriendPutInHandleReq{UserId: "u1", HandleResult: int32(constants.RefuseHandlerResult)},
			&socialmodels.FriendRequests{UserId: "u1", HandleResult: nullResult(constants.RefuseHandlerResult)}, xerr.ConflictError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateFriendHandleRequest(tt.in, tt.req)
			if tt.code == 0 {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if got := xerr.CodeFromError(err); got != tt.code {
				t.Fatalf("code = %d, want %d (err=%v)", got, tt.code, err)
			}
		})
	}
}

func TestValidateGroupHandleRequest(t *testing.T) {
	req := &socialmodels.GroupRequests{
		Id:           1,
		GroupId:      "g1",
		ReqId:        "u2",
		HandleResult: nullResult(constants.NoHandlerResult),
	}
	tests := []struct {
		name string
		in   *social.GroupPutInHandleReq
		req  *socialmodels.GroupRequests
		code int
	}{
		{"valid pass", &social.GroupPutInHandleReq{GroupReqId: 1, GroupId: "g1", HandleUid: "admin", HandleResult: int32(constants.PassHandlerResult)}, req, 0},
		{"empty operator", &social.GroupPutInHandleReq{GroupReqId: 1, GroupId: "g1", HandleResult: int32(constants.PassHandlerResult)}, req, xerr.UnauthorizedError},
		{"group mismatch", &social.GroupPutInHandleReq{GroupReqId: 1, GroupId: "g2", HandleUid: "admin", HandleResult: int32(constants.PassHandlerResult)}, req, xerr.RequestParamError},
		{"invalid result", &social.GroupPutInHandleReq{GroupReqId: 1, GroupId: "g1", HandleUid: "admin", HandleResult: 99}, req, xerr.RequestParamError},
		{"already passed", &social.GroupPutInHandleReq{GroupReqId: 1, GroupId: "g1", HandleUid: "admin", HandleResult: int32(constants.PassHandlerResult)},
			&socialmodels.GroupRequests{GroupId: "g1", HandleResult: nullResult(constants.PassHandlerResult)}, xerr.ConflictError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateGroupHandleRequest(tt.in, tt.req)
			if tt.code == 0 {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if got := xerr.CodeFromError(err); got != tt.code {
				t.Fatalf("code = %d, want %d (err=%v)", got, tt.code, err)
			}
		})
	}
}
