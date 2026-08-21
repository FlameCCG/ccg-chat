package socialmodels

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/zeromicro/go-zero/core/stores/cache"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
)

var _ GroupMembersModel = (*customGroupMembersModel)(nil)

type (
	// GroupMembersModel is an interface to be customized, add more methods here,
	// and implement the added methods in customGroupMembersModel.
	GroupMembersModel interface {
		groupMembersModel
		InsertWithSession(ctx context.Context, session sqlx.Session, data *GroupMembers) (sql.Result, error)
		FindByGroudIdAndUserId(ctx context.Context, userID, groupID string) (*GroupMembers, error)
		ListByUserId(ctx context.Context, userID string) ([]*GroupMembers, error)
		ListByGroupId(ctx context.Context, groupID string) ([]*GroupMembers, error)
		ListGroupIDsByUserID(ctx context.Context, userID string) ([]string, error)
		ListUserIDsByGroupID(ctx context.Context, groupID string) ([]string, error)
		// DeleteByIdsWithSession 在事务中按主键批量删除成员并失效行缓存
		// （建群补偿回滚用）。
		DeleteByIdsWithSession(ctx context.Context, session sqlx.Session, ids ...uint64) error
	}

	customGroupMembersModel struct {
		*defaultGroupMembersModel
	}
)

// NewGroupMembersModel returns a model for the database table.
func NewGroupMembersModel(conn sqlx.SqlConn, c cache.CacheConf) GroupMembersModel {
	return &customGroupMembersModel{
		defaultGroupMembersModel: newGroupMembersModel(conn, c),
	}
}

func (m *customGroupMembersModel) InsertWithSession(ctx context.Context, session sqlx.Session, data *GroupMembers) (sql.Result, error) {
	primaryKey := fmt.Sprintf("%s%v", cacheGroupMembersIdPrefix, data.Id)
	indexKey := fmt.Sprintf("%s%v:%v", cacheGroupMembersGroupIdUserIdPrefix, data.GroupId, data.UserId)
	userGroupsKey := fmt.Sprintf("%s%s", cacheGroupMembersUserGroupIDsPrefix, data.UserId)
	query := fmt.Sprintf("insert into %s (%s) values (?, ?, ?, ?, ?, ?, ?)", m.table, groupMembersRowsExpectAutoSet)
	return m.ExecCtx(ctx, func(ctx context.Context, conn sqlx.SqlConn) (sql.Result, error) {
		if session != nil {
			return session.ExecCtx(ctx, query, data.GroupId, data.UserId, data.RoleLevel, data.JoinTime, data.JoinSource, data.InviterUid, data.OperatorUid)
		}
		return conn.ExecCtx(ctx, query, data.GroupId, data.UserId, data.RoleLevel, data.JoinTime, data.JoinSource, data.InviterUid, data.OperatorUid)
	}, primaryKey, indexKey, userGroupsKey)
}

func (m *customGroupMembersModel) FindByGroudIdAndUserId(ctx context.Context, userID, groupID string) (*GroupMembers, error) {
	return m.FindOneByGroupIdUserId(ctx, groupID, userID)
}

func (m *customGroupMembersModel) ListByUserId(ctx context.Context, userID string) ([]*GroupMembers, error) {
	query := fmt.Sprintf("select %s from %s where `user_id` = ?", groupMembersRows, m.table)
	var members []*GroupMembers
	if err := m.QueryRowsNoCacheCtx(ctx, &members, query, userID); err != nil {
		return nil, err
	}
	return members, nil
}

func (m *customGroupMembersModel) ListByGroupId(ctx context.Context, groupID string) ([]*GroupMembers, error) {
	query := fmt.Sprintf("select %s from %s where `group_id` = ?", groupMembersRows, m.table)
	var members []*GroupMembers
	if err := m.QueryRowsNoCacheCtx(ctx, &members, query, groupID); err != nil {
		return nil, err
	}
	return members, nil
}

const cacheGroupMembersUserGroupIDsPrefix = "cache:groupMembers:user:groupIds:"

func (m *customGroupMembersModel) ListGroupIDsByUserID(ctx context.Context, userID string) ([]string, error) {
	key := fmt.Sprintf("%s%s", cacheGroupMembersUserGroupIDsPrefix, userID)
	var ids []string
	err := m.QueryRowCtx(ctx, &ids, key, func(ctx context.Context, conn sqlx.SqlConn, v any) error {
		var rows []struct {
			GroupID string `db:"group_id"`
		}
		if err := conn.QueryRowsCtx(ctx, &rows, fmt.Sprintf("select `group_id` from %s where `user_id` = ?", m.table), userID); err != nil {
			return err
		}
		res := make([]string, 0, len(rows))
		for _, row := range rows {
			res = append(res, row.GroupID)
		}
		target := v.(*[]string)
		*target = res
		return nil
	})
	if err != nil {
		return nil, err
	}
	return ids, nil
}

func (m *customGroupMembersModel) ListUserIDsByGroupID(ctx context.Context, groupID string) ([]string, error) {
	var rows []struct {
		UserID string `db:"user_id"`
	}
	if err := m.QueryRowsNoCacheCtx(ctx, &rows, fmt.Sprintf("select `user_id` from %s where `group_id` = ? order by `id`", m.table), groupID); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.UserID)
	}
	return ids, nil
}

func (m *customGroupMembersModel) DeleteByIdsWithSession(ctx context.Context, session sqlx.Session, ids ...uint64) error {
	if len(ids) == 0 {
		return nil
	}
	keys := make([]string, 0, len(ids)*2)
	placeholders := make([]string, 0, len(ids))
	args := make([]any, 0, len(ids))
	for _, id := range ids {
		keys = append(keys, fmt.Sprintf("%s%v", cacheGroupMembersIdPrefix, id))
		placeholders = append(placeholders, "?")
		args = append(args, id)
	}
	var userRows []struct {
		UserID string `db:"user_id"`
	}
	findQuery := fmt.Sprintf("select `user_id` from %s where `id` in (%s)", m.table, strings.Join(placeholders, ","))
	if err := m.QueryRowsNoCacheCtx(ctx, &userRows, findQuery, args...); err == nil {
		for _, row := range userRows {
			keys = append(keys, fmt.Sprintf("%s%s", cacheGroupMembersUserGroupIDsPrefix, row.UserID))
		}
	}
	query := fmt.Sprintf("delete from %s where `id` in (%s)", m.table, strings.Join(placeholders, ","))
	_, err := m.ExecCtx(ctx, func(ctx context.Context, conn sqlx.SqlConn) (result sql.Result, err error) {
		if session != nil {
			return session.ExecCtx(ctx, query, args...)
		}
		return conn.ExecCtx(ctx, query, args...)
	}, keys...)
	return err
}
