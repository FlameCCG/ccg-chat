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
	"ccg-chat/pkg/wuid"
	"ccg-chat/pkg/xerr"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
)

type GroupCreateLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewGroupCreateLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GroupCreateLogic {
	return &GroupCreateLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *GroupCreateLogic) GroupCreate(in *social.GroupCreateReq) (*social.GroupCreateResp, error) {
	groupId, err := wuid.GenUid(l.svcCtx.Config.Mysql.DataSource)
	if err != nil {
		return nil, errors.Wrapf(xerr.NewInternalErr(), "generate group id error: %v", err)
	}
	groups := &socialmodels.Groups{
		Id:            groupId,
		Name:          in.Name,
		Icon:          in.Icon,
		CreatorUid:    in.CreatorUid,
		IsVerify:      in.IsVerify,
		CreatedAt:     sql.NullTime{Time: time.Now(), Valid: true},
		UpdatedAt:     sql.NullTime{Time: time.Now(), Valid: true},
		MemberCount:   1,
		MemberVersion: 1,
	}

	err = l.svcCtx.GroupsModel.Trans(l.ctx, func(ctx context.Context, session sqlx.Session) error {
		_, err := l.svcCtx.GroupsModel.InsertWithSession(ctx, session, groups)
		if err != nil {
			return errors.Wrapf(xerr.NewDBErr(), "insert group err %v req %v", err, in)
		}
		_, err = l.svcCtx.GroupMembersModel.InsertWithSession(ctx, session, &socialmodels.GroupMembers{
			GroupId:   groups.Id,
			UserId:    in.CreatorUid,
			RoleLevel: int64(constants.CreatorGroupRoleLevel),
			JoinTime:  sql.NullTime{Time: time.Now(), Valid: true},
		})
		if err != nil {
			return errors.Wrapf(xerr.NewDBErr(), "insert group member err %v req %v", err, in)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	publishMembershipEvent(l.ctx, l.svcCtx, groups.Id, in.CreatorUid, imcontract.MembershipEventJoined, groups.MemberVersion)

	return &social.GroupCreateResp{
		Id: groups.Id,
	}, nil
}
