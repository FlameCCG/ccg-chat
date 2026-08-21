package logic

import (
	"context"
	"database/sql"
	"time"

	"ccg-chat/apps/social/rpc/internal/svc"
	"ccg-chat/apps/social/rpc/social"
	"ccg-chat/apps/social/socialmodels"
	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/imcontract"
	"ccg-chat/pkg/xerr"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
)

type GroupPutinLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewGroupPutinLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GroupPutinLogic {
	return &GroupPutinLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *GroupPutinLogic) GroupPutin(in *social.GroupPutinReq) (*social.GroupPutinResp, error) {
	userGroupMember, err := l.svcCtx.GroupMembersModel.FindByGroudIdAndUserId(l.ctx, in.ReqId, in.GroupId)
	if err != nil && err != socialmodels.ErrNotFound {
		return nil, errors.Wrapf(xerr.NewDBErr(), "find group member by group id and req id err %v, req %v, %v", err, in.GroupId, in.ReqId)
	}

	// 已经是群成员：幂等成功返回。首次入群可能已加成员但 im 会话建立失败，
	// 客户端重试本接口时靠这里放行，继续补齐会话建立。
	if userGroupMember != nil {
		return &social.GroupPutinResp{GroupId: in.GroupId}, nil
	}

	groupReq, err := l.svcCtx.GroupRequestsModel.FindByGroupIdAndReqId(l.ctx, in.GroupId, in.ReqId)
	if err != nil && err != socialmodels.ErrNotFound {
		return nil, errors.Wrapf(xerr.NewDBErr(), "find group req by group id and user id err %v, req %v, %v", err, in.GroupId, in.ReqId)
	}
	if groupReq != nil {
		// 已经有申请记录
		return &social.GroupPutinResp{}, nil
	}

	groupReq = &socialmodels.GroupRequests{
		ReqId:   in.ReqId,
		GroupId: in.GroupId,
		ReqMsg: sql.NullString{
			String: in.ReqMsg,
			Valid:  true,
		},
		ReqTime: sql.NullTime{
			Time:  time.Unix(in.ReqTime, 0),
			Valid: true,
		},
		JoinSource: sql.NullInt64{
			Int64: int64(in.JoinSource),
			Valid: true,
		},
		InviterUserId: sql.NullString{
			String: in.InviterUid,
			Valid:  true,
		},
	}

	groupInfo, err := l.svcCtx.GroupsModel.FindOne(l.ctx, in.GroupId)
	if err != nil {
		return nil, errors.Wrapf(xerr.NewDBErr(), "find group by group id err %v, req %v", err, in.GroupId)
	}

	// 验证是否需要审批
	joinSource := constants.GroupJoinSource(in.JoinSource)
	inviterRole := constants.GroupRoleLevel(0)
	if groupInfo.IsVerify && joinSource != constants.PutInGroupJoinSource && in.InviterUid != "" {
		inviteGroupMember, err := l.svcCtx.GroupMembersModel.FindByGroudIdAndUserId(l.ctx, in.InviterUid, in.GroupId)
		if err != nil && err != socialmodels.ErrNotFound {
			return nil, errors.Wrapf(xerr.NewDBErr(), "find inviter member err %v", err)
		}
		if inviteGroupMember != nil {
			inviterRole = constants.GroupRoleLevel(inviteGroupMember.RoleLevel)
		}
	}
	autoPass, handleUserId := decideGroupPutinAutoPass(groupInfo.IsVerify, joinSource, in.InviterUid, inviterRole)
	if handleUserId != "" {
		groupReq.HandleUserId = sql.NullString{
			String: handleUserId,
			Valid:  true,
		}
	}

	if autoPass {
		groupReq.HandleResult = sql.NullInt64{
			Int64: int64(constants.PassHandlerResult),
			Valid: true,
		}
		var memberVersion uint64
		err = l.svcCtx.GroupRequestsModel.Trans(l.ctx, func(ctx context.Context, session sqlx.Session) error {
			if _, err := l.svcCtx.GroupRequestsModel.InsertOrReset(ctx, session, groupReq); err != nil {
				return errors.Wrapf(xerr.NewDBErr(), "insert group req err %v", err)
			}
			var changeErr error
			_, memberVersion, changeErr = l.svcCtx.GroupsModel.ChangeMemberCount(ctx, session, in.GroupId, 1)
			if changeErr != nil {
				return errors.Wrapf(xerr.NewConflictErr("群成员已达上限"), "increment group member count err %v", changeErr)
			}
			groupMember := &socialmodels.GroupMembers{
				GroupId:     in.GroupId,
				UserId:      in.ReqId,
				RoleLevel:   int64(constants.AtLargeGroupRoleLevel),
				OperatorUid: sql.NullString{String: in.InviterUid, Valid: in.InviterUid != ""},
			}
			if _, err := l.svcCtx.GroupMembersModel.InsertWithSession(ctx, session, groupMember); err != nil {
				return errors.Wrapf(xerr.NewDBErr(), "insert group member err %v", err)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		publishMembershipEvent(l.ctx, l.svcCtx, in.GroupId, in.ReqId, imcontract.MembershipEventJoined, memberVersion)
		return &social.GroupPutinResp{GroupId: groupReq.GroupId}, nil
	}

	// 需要管理员审批
	groupReq.HandleResult = sql.NullInt64{
		Int64: int64(constants.NoHandlerResult),
		Valid: true,
	}
	if _, err := l.svcCtx.GroupRequestsModel.InsertOrReset(l.ctx, nil, groupReq); err != nil {
		return nil, errors.Wrapf(xerr.NewDBErr(), "insert group req err %v", err)
	}
	return &social.GroupPutinResp{}, nil
}
