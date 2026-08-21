package logic

import (
	"context"
	"database/sql"
	"time"

	"ccg-chat/apps/social/rpc/internal/svc"
	"ccg-chat/apps/social/rpc/social"
	"ccg-chat/apps/social/socialmodels"
	"ccg-chat/apps/user/models"
	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/imcontract"
	"ccg-chat/pkg/xerr"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
)

type GroupPutInHandleLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

var (
	ErrGroupReqBeforePass   = xerr.NewConflictErr("请求已通过")
	ErrGroupReqBeforeRefuse = xerr.NewConflictErr("请求已拒绝")
)

func NewGroupPutInHandleLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GroupPutInHandleLogic {
	return &GroupPutInHandleLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

// 申请入群处理
func (l *GroupPutInHandleLogic) GroupPutInHandle(in *social.GroupPutInHandleReq) (*social.GroupPutInHandleResp, error) {
	if in.HandleUid == "" {
		return nil, errors.Wrapf(xerr.NewUnauthorizedErr("缺少审批人身份"), "empty handle uid for group request %d", in.GroupReqId)
	}

	groupReq, err := l.svcCtx.GroupRequestsModel.FindOne(l.ctx, uint64(in.GroupReqId))
	if err != nil {
		if errors.Is(err, models.ErrNotFound) || errors.Is(err, sqlx.ErrNotFound) || errors.Is(err, socialmodels.ErrNotFound) {
			return nil, errors.Wrapf(xerr.NewNotFoundErr("请求不存在"), "find group req err %v req %v", err, in.GroupReqId)
		}
		return nil, errors.Wrapf(xerr.NewDBErr(), "find group req err %v req %v", err, in.GroupReqId)
	}

	if in.GroupId != "" && in.GroupId != groupReq.GroupId {
		return nil, errors.Wrapf(xerr.NewParamErr("申请记录与目标群组不匹配"), "group mismatch: req group %s, in group %s", groupReq.GroupId, in.GroupId)
	}

	// 必须以当前审批人和目标群查询有效管理员身份
	handleUser, err := l.svcCtx.GroupMembersModel.FindByGroudIdAndUserId(l.ctx, in.HandleUid, groupReq.GroupId)
	if err != nil && !errors.Is(err, models.ErrNotFound) && !errors.Is(err, sqlx.ErrNotFound) && !errors.Is(err, socialmodels.ErrNotFound) {
		return nil, errors.Wrapf(xerr.NewDBErr(), "find group member err %v req %v", err, in.HandleUid)
	}
	if handleUser == nil {
		return nil, errors.Wrapf(xerr.NewForbiddenErr("处理用户不在此群组中"), "find group member err %v req %v", err, in.HandleUid)
	}

	if handleUser.RoleLevel != int64(constants.CreatorGroupRoleLevel) &&
		handleUser.RoleLevel != int64(constants.ManagerGroupRoleLevel) {
		return nil, errors.Wrapf(xerr.NewForbiddenErr("处理用户不是群主或管理员"), "user %s is not creator or manager in group %s", in.HandleUid, groupReq.GroupId)
	}

	if err := validateGroupHandleRequest(in, groupReq); err != nil {
		// Idempotent success: the API layer can retry IM conversation setup
		// after a transient failure.
		if xerr.CodeFromError(err) == xerr.ConflictError &&
			constants.HandlerResult(groupReq.HandleResult.Int64) == constants.PassHandlerResult &&
			constants.HandlerResult(in.HandleResult) == constants.PassHandlerResult {
			return &social.GroupPutInHandleResp{GroupId: groupReq.GroupId, ReqId: groupReq.ReqId}, nil
		}
		return nil, err
	}
	resp := &social.GroupPutInHandleResp{GroupId: groupReq.GroupId, ReqId: groupReq.ReqId}

	now := time.Now()
	handleTime := sql.NullTime{Time: now, Valid: true}
	handleUserId := sql.NullString{String: in.HandleUid, Valid: true}

	var memberVersion uint64
	err = l.svcCtx.GroupRequestsModel.Trans(l.ctx, func(ctx context.Context, session sqlx.Session) error {
		affected, err := l.svcCtx.GroupRequestsModel.UpdateHandleResult(
			ctx, session, groupReq.Id, int64(constants.NoHandlerResult),
			int64(in.HandleResult), handleUserId, handleTime)
		if err != nil {
			return errors.Wrapf(xerr.NewDBErr(), "update group req err %v req %v", err, groupReq.Id)
		}
		if !affected {
			return errors.WithStack(ErrGroupReqBeforePass)
		}

		if constants.HandlerResult(in.HandleResult) != constants.PassHandlerResult {
			return nil
		}
		var changeErr error
		_, memberVersion, changeErr = l.svcCtx.GroupsModel.ChangeMemberCount(ctx, session, groupReq.GroupId, 1)
		if changeErr != nil {
			return errors.Wrapf(xerr.NewConflictErr("群成员已达上限"), "increment group member count err %v", changeErr)
		}
		groupMember := &socialmodels.GroupMembers{
			GroupId:     groupReq.GroupId,
			UserId:      groupReq.ReqId,
			RoleLevel:   int64(constants.AtLargeGroupRoleLevel),
			OperatorUid: sql.NullString{String: in.HandleUid, Valid: in.HandleUid != ""},
		}
		if _, err = l.svcCtx.GroupMembersModel.InsertWithSession(ctx, session, groupMember); err != nil {
			return errors.Wrapf(xerr.NewDBErr(), "insert group member err %v req %v", err, groupMember)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if constants.HandlerResult(in.HandleResult) == constants.PassHandlerResult {
		publishMembershipEvent(l.ctx, l.svcCtx, groupReq.GroupId, groupReq.ReqId, imcontract.MembershipEventJoined, memberVersion)
	}
	return resp, nil
}
