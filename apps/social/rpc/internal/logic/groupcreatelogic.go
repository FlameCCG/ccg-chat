package logic

import (
	"context"
	"database/sql"
	"easy-chat/ccg-chat/apps/social/socialmodels"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/wuid"
	"easy-chat/ccg-chat/pkg/xerr"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
	"time"

	"easy-chat/ccg-chat/apps/social/rpc/internal/svc"
	"easy-chat/ccg-chat/apps/social/rpc/social"

	"github.com/zeromicro/go-zero/core/logx"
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
		Id:         groupId,
		Name:       in.Name,
		Icon:       in.Icon,
		CreatorUid: in.CreatorUid,
		//IsVerify:   true,
		IsVerify:  false, // 默认进群不验证
		CreatedAt: sql.NullTime{Time: time.Now(), Valid: true},
		UpdatedAt: sql.NullTime{Time: time.Now(), Valid: true},
	}

	err = l.svcCtx.GroupsModel.Trans(l.ctx, func(ctx context.Context, session sqlx.Session) error {
		_, err := l.svcCtx.GroupsModel.Insert(l.ctx, session, groups)
		if err != nil {
			return errors.Wrapf(xerr.NewDBErr(), "insert group err %v req %v", err, in)
		}
		_, err = l.svcCtx.GroupMembersModel.Insert(l.ctx, session, &socialmodels.GroupMembers{
			GroupId:   groups.Id,
			UserId:    in.CreatorUid,
			RoleLevel: int(constants.CreatorGroupRoleLevel),
			JoinTime:  sql.NullTime{Time: time.Now(), Valid: true},
		})
		if err != nil {
			return errors.Wrapf(xerr.NewDBErr(), "insert group member err %v req %v", err, in)
		}
		return nil
	})
	return &social.GroupCreateResp{
		Id: groups.Id,
	}, err
}
