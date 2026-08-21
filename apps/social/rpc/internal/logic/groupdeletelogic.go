package logic

import (
	"context"

	"ccg-chat/apps/social/rpc/internal/svc"
	"ccg-chat/apps/social/rpc/social"
	"ccg-chat/apps/social/socialmodels"
	"ccg-chat/pkg/imcontract"
	"ccg-chat/pkg/xerr"

	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
)

type GroupDeleteLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewGroupDeleteLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GroupDeleteLogic {
	return &GroupDeleteLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

// GroupDelete 建群跨服务补偿：MySQL 群已建但 im 会话建立失败且重试耗尽时，
// 回滚删除"刚创建、仅有创建者一个成员"的群，避免"有群无会话"的永久不一致。
//
// 防误用约束：仅允许删除创建者自己的、除创建者外没有任何成员的群。
// 带成员的常规解散群不在本接口职责内。
func (l *GroupDeleteLogic) GroupDelete(in *social.GroupDeleteReq) (*social.GroupDeleteResp, error) {
	if in.GroupId == "" || in.CreatorUid == "" {
		return nil, errors.Wrapf(xerr.NewParamErr("groupId 与 creatorUid 不能为空"), "req: %v", in)
	}

	group, err := l.svcCtx.GroupsModel.FindOne(l.ctx, in.GroupId)
	if err != nil {
		if errors.Is(err, socialmodels.ErrNotFound) {
			// 幂等成功：群已删除（补偿重试场景）
			return &social.GroupDeleteResp{}, nil
		}
		return nil, errors.Wrapf(xerr.NewDBErr(), "find group err %v req %v", err, in)
	}
	if group.CreatorUid != in.CreatorUid {
		return nil, errors.Wrapf(xerr.NewForbiddenErr("仅群创建者可作为建群补偿删除该群"),
			"operator %s is not creator of group %s", in.CreatorUid, in.GroupId)
	}

	members, err := l.svcCtx.GroupMembersModel.ListByGroupId(l.ctx, in.GroupId)
	if err != nil {
		return nil, errors.Wrapf(xerr.NewDBErr(), "list group members err %v req %v", err, in)
	}
	if len(members) != 1 || members[0].UserId != in.CreatorUid {
		return nil, errors.Wrapf(xerr.NewConflictErr("群已有其他成员，不能作为建群补偿删除"),
			"group %s has %d members", in.GroupId, len(members))
	}

	err = l.svcCtx.GroupsModel.Trans(l.ctx, func(ctx context.Context, session sqlx.Session) error {
		if err := l.svcCtx.GroupMembersModel.DeleteByIdsWithSession(ctx, session, members[0].Id); err != nil {
			return errors.Wrapf(xerr.NewDBErr(), "delete group member err %v req %v", err, in)
		}
		if err := l.svcCtx.GroupsModel.DeleteWithSession(ctx, session, in.GroupId); err != nil {
			return errors.Wrapf(xerr.NewDBErr(), "delete group err %v req %v", err, in)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	publishMembershipEvent(l.ctx, l.svcCtx, in.GroupId, in.CreatorUid, imcontract.MembershipEventRemoved, group.MemberVersion+1)

	return &social.GroupDeleteResp{}, nil
}
