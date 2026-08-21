package socialmodels

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/zeromicro/go-zero/core/stores/cache"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
)

var _ GroupsModel = (*customGroupsModel)(nil)

var ErrGroupMemberLimit = errors.New("group member limit reached")

type (
	// GroupsModel is an interface to be customized, add more methods here,
	// and implement the added methods in customGroupsModel.
	GroupsModel interface {
		groupsModel
		Trans(ctx context.Context, fn func(context.Context, sqlx.Session) error) error
		InsertWithSession(ctx context.Context, session sqlx.Session, data *Groups) (sql.Result, error)
		ListByGroupIds(ctx context.Context, ids []string) ([]*Groups, error)
		ChangeMemberCount(ctx context.Context, session sqlx.Session, groupID string, delta int64) (memberCount, memberVersion uint64, err error)
		// DeleteWithSession 在事务中按 id 删除群并失效行缓存（建群补偿回滚用）。
		DeleteWithSession(ctx context.Context, session sqlx.Session, id string) error
	}

	customGroupsModel struct {
		*defaultGroupsModel
	}
)

// NewGroupsModel returns a model for the database table.
func NewGroupsModel(conn sqlx.SqlConn, c cache.CacheConf) GroupsModel {
	return &customGroupsModel{
		defaultGroupsModel: newGroupsModel(conn, c),
	}
}

func (m *customGroupsModel) Trans(ctx context.Context, fn func(context.Context, sqlx.Session) error) error {
	return m.TransactCtx(ctx, fn)
}

func (m *customGroupsModel) InsertWithSession(ctx context.Context, session sqlx.Session, data *Groups) (sql.Result, error) {
	key := fmt.Sprintf("%s%v", cacheGroupsIdPrefix, data.Id)
	query := fmt.Sprintf("insert into %s (%s) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", m.table, groupsRowsExpectAutoSet)
	return m.ExecCtx(ctx, func(ctx context.Context, conn sqlx.SqlConn) (sql.Result, error) {
		return session.ExecCtx(ctx, query, data.Id, data.Name, data.Icon, data.Status, data.CreatorUid, data.GroupType,
			data.IsVerify, data.Notification, data.NotificationUid, data.MemberCount, data.MemberVersion, data.CreatedAt, data.UpdatedAt)
	}, key)
}

func (m *customGroupsModel) ListByGroupIds(ctx context.Context, ids []string) ([]*Groups, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	query := fmt.Sprintf("select %s from %s where `id` in (%s)", groupsRows, m.table, strings.Repeat("?,", len(ids)-1)+"?")
	args := make([]any, len(ids))
	for index, id := range ids {
		args[index] = id
	}
	var groups []*Groups
	if err := m.QueryRowsNoCacheCtx(ctx, &groups, query, args...); err != nil {
		return nil, err
	}
	return groups, nil
}

func (m *customGroupsModel) ChangeMemberCount(ctx context.Context, session sqlx.Session, groupID string, delta int64) (uint64, uint64, error) {
	if session == nil || (delta != 1 && delta != -1) {
		return 0, 0, ErrGroupMemberLimit
	}
	key := fmt.Sprintf("%s%v", cacheGroupsIdPrefix, groupID)
	query := fmt.Sprintf("update %s set `member_count` = `member_count` + ?, `member_version` = `member_version` + 1 where `id` = ? and `member_count` + ? between 0 and 10000", m.table)
	result, err := m.ExecCtx(ctx, func(ctx context.Context, _ sqlx.SqlConn) (sql.Result, error) {
		return session.ExecCtx(ctx, query, delta, groupID, delta)
	}, key)
	if err != nil {
		return 0, 0, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return 0, 0, err
	}
	if affected != 1 {
		return 0, 0, ErrGroupMemberLimit
	}
	var state struct {
		MemberCount   uint64 `db:"member_count"`
		MemberVersion uint64 `db:"member_version"`
	}
	selectQuery := fmt.Sprintf("select `member_count`, `member_version` from %s where `id` = ?", m.table)
	if err := session.QueryRowCtx(ctx, &state, selectQuery, groupID); err != nil {
		return 0, 0, err
	}
	return state.MemberCount, state.MemberVersion, nil
}

func (m *customGroupsModel) DeleteWithSession(ctx context.Context, session sqlx.Session, id string) error {
	groupsIdKey := fmt.Sprintf("%s%v", cacheGroupsIdPrefix, id)
	query := fmt.Sprintf("delete from %s where `id` = ?", m.table)
	_, err := m.ExecCtx(ctx, func(ctx context.Context, conn sqlx.SqlConn) (result sql.Result, err error) {
		if session != nil {
			return session.ExecCtx(ctx, query, id)
		}
		return conn.ExecCtx(ctx, query, id)
	}, groupsIdKey)
	return err
}
