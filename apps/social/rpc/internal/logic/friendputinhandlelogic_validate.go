package logic

import (
	"ccg-chat/apps/social/rpc/social"
	"ccg-chat/apps/social/socialmodels"
	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/xerr"
)

func validateFriendHandleRequest(in *social.FriendPutInHandleReq, req *socialmodels.FriendRequests) error {
	if in.UserId == "" {
		return xerr.NewUnauthorizedErr("缺少审批人身份")
	}
	if req.UserId != in.UserId {
		return xerr.NewForbiddenErr("无权处理他人的好友申请")
	}
	if constants.HandlerResult(in.HandleResult) != constants.PassHandlerResult &&
		constants.HandlerResult(in.HandleResult) != constants.RefuseHandlerResult {
		return xerr.NewParamErr("无效的处理结果")
	}
	switch constants.HandlerResult(req.HandleResult.Int64) {
	case constants.PassHandlerResult:
		return ErrFriendReqBeforePass
	case constants.RefuseHandlerResult:
		return ErrFriendReqBeforeReject
	default:
		return nil
	}
}
