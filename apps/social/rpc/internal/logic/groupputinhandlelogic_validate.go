package logic

import (
	"easy-chat/ccg-chat/apps/social/rpc/social"
	"easy-chat/ccg-chat/apps/social/socialmodels"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/xerr"
)

func validateGroupHandleRequest(in *social.GroupPutInHandleReq, req *socialmodels.GroupRequests) error {
	if in.HandleUid == "" {
		return xerr.NewUnauthorizedErr("缺少审批人身份")
	}
	if in.GroupId != "" && in.GroupId != req.GroupId {
		return xerr.NewParamErr("申请记录与目标群组不匹配")
	}
	if constants.HandlerResult(in.HandleResult) != constants.PassHandlerResult &&
		constants.HandlerResult(in.HandleResult) != constants.RefuseHandlerResult {
		return xerr.NewParamErr("无效的处理结果")
	}
	switch constants.HandlerResult(req.HandleResult.Int64) {
	case constants.PassHandlerResult:
		return ErrGroupReqBeforePass
	case constants.RefuseHandlerResult:
		return ErrGroupReqBeforeRefuse
	default:
		return nil
	}
}
