package socialmodels

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/zeromicro/go-zero/core/stores/cache"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
)

var _ FriendRequestsModel = (*customFriendRequestsModel)(nil)

type (
	// FriendRequestsModel is an interface to be customized, add more methods here,
	// and implement the added methods in customFriendRequestsModel.
	FriendRequestsModel interface {
		friendRequestsModel
	}

	customFriendRequestsModel struct {
		*defaultFriendRequestsModel
	}
)

// NewFriendRequestsModel returns a model for the database table.
func NewFriendRequestsModel(conn sqlx.SqlConn, c cache.CacheConf, opts ...cache.Option) FriendRequestsModel {
	return &customFriendRequestsModel{
		defaultFriendRequestsModel: newFriendRequestsModel(conn, c, opts...),
	}
}

// UpdateHandleResult is a conditional, single-statement state transition.
// It returns false when another transaction changed the request first, which
// makes the approve/reject path safe against TOCTOU races.
func (m *customFriendRequestsModel) UpdateHandleResult(ctx context.Context, session sqlx.Session,
	id uint64, expect int64, handleResult int64, handleMsg sql.NullString, handledAt sql.NullTime) (bool, error) {
	key := fmt.Sprintf("%s%v", cacheFriendRequestsIdPrefix, id)
	res, err := m.ExecCtx(ctx, func(ctx context.Context, conn sqlx.SqlConn) (sql.Result, error) {
		query := fmt.Sprintf(
			"update %s set `handle_result` = ?, `handle_msg` = ?, `handled_at` = ? where `id` = ? and `handle_result` = ?",
			m.table)
		if session != nil {
			return session.ExecCtx(ctx, query, handleResult, handleMsg, handledAt, id, expect)
		}
		return conn.ExecCtx(ctx, query, handleResult, handleMsg, handledAt, id, expect)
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
