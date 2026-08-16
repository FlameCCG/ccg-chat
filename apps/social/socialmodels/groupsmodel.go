package socialmodels

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/zeromicro/go-zero/core/stores/cache"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
)

var _ GroupsModel = (*customGroupsModel)(nil)

type (
	// GroupsModel is an interface to be customized, add more methods here,
	// and implement the added methods in customGroupsModel.
	GroupsModel interface {
		groupsModel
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
