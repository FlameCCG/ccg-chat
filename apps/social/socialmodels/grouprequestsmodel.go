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
		Trans(ctx context.Context, fn func(context.Context, sqlx.Session) error) error
		InsertOrReset(ctx context.Context, session sqlx.Session, data *GroupRequests) (sql.Result, error)
		FindByGroupIdAndReqId(ctx context.Context, groupId, reqId string) (*GroupRequests, error)
		ListNoHandler(ctx context.Context, groupId string) ([]*GroupRequests, error)
		UpdateHandleResult(ctx context.Context, session sqlx.Session,
			id uint64, expect, handleResult int64, handleUserId sql.NullString, handleTime sql.NullTime) (bool, error)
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

func (m *customGroupRequestsModel) Trans(ctx context.Context, fn func(context.Context, sqlx.Session) error) error {
	return m.TransactCtx(ctx, fn)
}

func (m *customGroupRequestsModel) InsertOrReset(ctx context.Context, session sqlx.Session, data *GroupRequests) (sql.Result, error) {
	key := fmt.Sprintf("%s%v", cacheGroupRequestsIdPrefix, data.Id)
	query := fmt.Sprintf("insert into %s (%s) values (?, ?, ?, ?, ?, ?, ?, ?, ?) on duplicate key update `req_msg` = values(`req_msg`), `req_time` = values(`req_time`), `join_source` = values(`join_source`), `inviter_user_id` = values(`inviter_user_id`), `handle_user_id` = values(`handle_user_id`), `handle_time` = values(`handle_time`), `handle_result` = values(`handle_result`)", m.table, groupRequestsRowsExpectAutoSet)
	return m.ExecCtx(ctx, func(ctx context.Context, conn sqlx.SqlConn) (sql.Result, error) {
		if session != nil {
			return session.ExecCtx(ctx, query, data.ReqId, data.GroupId, data.ReqMsg, data.ReqTime, data.JoinSource, data.InviterUserId, data.HandleUserId, data.HandleTime, data.HandleResult)
		}
		return conn.ExecCtx(ctx, query, data.ReqId, data.GroupId, data.ReqMsg, data.ReqTime, data.JoinSource, data.InviterUserId, data.HandleUserId, data.HandleTime, data.HandleResult)
	}, key)
}

func (m *customGroupRequestsModel) FindByGroupIdAndReqId(ctx context.Context, groupId, reqId string) (*GroupRequests, error) {
	return m.FindOneByGroupIdReqId(ctx, groupId, reqId)
}

func (m *customGroupRequestsModel) ListNoHandler(ctx context.Context, groupId string) ([]*GroupRequests, error) {
	query := fmt.Sprintf("select %s from %s where `group_id` = ? and `handle_result` = 1", groupRequestsRows, m.table)
	var requests []*GroupRequests
	if err := m.QueryRowsNoCacheCtx(ctx, &requests, query, groupId); err != nil {
		return nil, err
	}
	return requests, nil
}

// UpdateHandleResult performs a conditional pending-state transition.
func (m *customGroupRequestsModel) UpdateHandleResult(ctx context.Context, session sqlx.Session,
	id uint64, expect, handleResult int64, handleUserId sql.NullString, handleTime sql.NullTime) (bool, error) {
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
