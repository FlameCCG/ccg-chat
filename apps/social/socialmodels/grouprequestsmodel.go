package socialmodels

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/zeromicro/go-zero/core/stores/cache"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
)

var _ GroupRequestsModel = (*customGroupRequestsModel)(nil)

type (
	// GroupRequestsModel is an interface to be customized, add more methods here,
	// and implement the added methods in customGroupRequestsModel.
	GroupRequestsModel interface {
		groupRequestsModel
	}

	customGroupRequestsModel struct {
		*defaultGroupRequestsModel
	}
)

// NewGroupRequestsModel returns a model for the database table.
func NewGroupRequestsModel(conn sqlx.SqlConn, c cache.CacheConf) GroupRequestsModel {
	return &customGroupRequestsModel{
		defaultGroupRequestsModel: newGroupRequestsModel(conn, c),
	}
}

// UpdateHandleResult performs a conditional pending-state transition.
func (m *customGroupRequestsModel) UpdateHandleResult(ctx context.Context, session sqlx.Session,
	id int64, expect, handleResult int64, handleUserId sql.NullString, handleTime sql.NullTime) (bool, error) {
	key := fmt.Sprintf("%s%v", cacheGroupRequestsIdPrefix, id)
	res, err := m.ExecCtx(ctx, func(ctx context.Context, conn sqlx.SqlConn) (sql.Result, error) {
		query := fmt.Sprintf(
			"update %s set `handle_result` = ?, `handle_user_id` = ?, `handle_time` = ? where `id` = ? and `handle_result` = ?",
			m.table)
		if session != nil {
			return session.ExecCtx(ctx, query, handleResult, handleUserId, handleTime, id, expect)
		}
		return conn.ExecCtx(ctx, query, handleResult, handleUserId, handleTime, id, expect)
	}, key)
	if err != nil {
		return false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected == 1, nil
}
