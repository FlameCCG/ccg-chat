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
		// DeleteByIdsWithSession 在事务中按主键批量删除成员并失效行缓存
		// （建群补偿回滚用）。
		DeleteByIdsWithSession(ctx context.Context, session sqlx.Session, ids ...int64) error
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

func (m *customGroupMembersModel) DeleteByIdsWithSession(ctx context.Context, session sqlx.Session, ids ...int64) error {
	if len(ids) == 0 {
		return nil
	}
	keys := make([]string, 0, len(ids))
	placeholders := make([]string, 0, len(ids))
	args := make([]any, 0, len(ids))
	for _, id := range ids {
		keys = append(keys, fmt.Sprintf("%s%v", cacheGroupMembersIdPrefix, id))
		placeholders = append(placeholders, "?")
		args = append(args, id)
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
