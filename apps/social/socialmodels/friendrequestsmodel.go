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
		Trans(ctx context.Context, fn func(context.Context, sqlx.Session) error) error
		InsertOrReset(ctx context.Context, session sqlx.Session, data *FriendRequests) (sql.Result, error)
		FindByReqUidAndUserId(ctx context.Context, reqUid, userId string) (*FriendRequests, error)
		ListNoHandler(ctx context.Context, userId string) ([]*FriendRequests, error)
		UpdateHandleResult(ctx context.Context, session sqlx.Session,
			id uint64, expect, handleResult int64, handleMsg sql.NullString, handledAt sql.NullTime) (bool, error)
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

func (m *customFriendRequestsModel) Trans(ctx context.Context, fn func(context.Context, sqlx.Session) error) error {
	return m.TransactCtx(ctx, fn)
}

func (m *customFriendRequestsModel) InsertOrReset(ctx context.Context, session sqlx.Session, data *FriendRequests) (sql.Result, error) {
	key := fmt.Sprintf("%s%v", cacheFriendRequestsIdPrefix, data.Id)
	query := fmt.Sprintf("insert into %s (%s) values (?, ?, ?, ?, ?, ?, ?) on duplicate key update `req_msg` = values(`req_msg`), `req_time` = values(`req_time`), `handle_result` = values(`handle_result`), `handle_msg` = values(`handle_msg`), `handled_at` = values(`handled_at`)", m.table, friendRequestsRowsExpectAutoSet)
	return m.ExecCtx(ctx, func(ctx context.Context, conn sqlx.SqlConn) (sql.Result, error) {
		if session != nil {
			return session.ExecCtx(ctx, query, data.UserId, data.ReqUid, data.ReqMsg, data.ReqTime, data.HandleResult, data.HandleMsg, data.HandledAt)
		}
		return conn.ExecCtx(ctx, query, data.UserId, data.ReqUid, data.ReqMsg, data.ReqTime, data.HandleResult, data.HandleMsg, data.HandledAt)
	}, key)
}

func (m *customFriendRequestsModel) FindByReqUidAndUserId(ctx context.Context, reqUid, userId string) (*FriendRequests, error) {
	query := fmt.Sprintf("select %s from %s where `req_uid` = ? and `user_id` = ? and `handle_result` = 1", friendRequestsRows, m.table)
	var request FriendRequests
	if err := m.QueryRowNoCacheCtx(ctx, &request, query, reqUid, userId); err != nil {
		return nil, err
	}
	return &request, nil
}

func (m *customFriendRequestsModel) ListNoHandler(ctx context.Context, userId string) ([]*FriendRequests, error) {
	query := fmt.Sprintf("select %s from %s where `handle_result` = 1 and `user_id` = ?", friendRequestsRows, m.table)
	var requests []*FriendRequests
	if err := m.QueryRowsNoCacheCtx(ctx, &requests, query, userId); err != nil {
		return nil, err
	}
	return requests, nil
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
