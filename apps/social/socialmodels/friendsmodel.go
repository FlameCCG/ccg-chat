package socialmodels

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/zeromicro/go-zero/core/stores/cache"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
)

var _ FriendsModel = (*customFriendsModel)(nil)

type (
	// FriendsModel is an interface to be customized, add more methods here,
	// and implement the added methods in customFriendsModel.
	FriendsModel interface {
		friendsModel
		FriendByUidFid(ctx context.Context, uid, fid string) (*Friends, error)
		ListByUid(ctx context.Context, uid string) ([]*Friends, error)
		// InsertsIgnoreDuplicate 批量插入好友关系，已存在的 (user_id, friend_uid)
		// 行被忽略而非报错。好友关系有唯一索引，"通过正向申请"与"自动通过反向
		// 申请"可能并发插入相同的两行，纯 INSERT 会撞唯一键导致整个事务回滚。
		InsertsIgnoreDuplicate(ctx context.Context, session sqlx.Session, data ...*Friends) (sql.Result, error)
	}

	customFriendsModel struct {
		*defaultFriendsModel
	}
)

// NewFriendsModel returns a model for the database table.
func NewFriendsModel(conn sqlx.SqlConn, c cache.CacheConf, opts ...cache.Option) FriendsModel {
	return &customFriendsModel{
		defaultFriendsModel: newFriendsModel(conn, c, opts...),
	}
}

func (m *customFriendsModel) FriendByUidFid(ctx context.Context, uid, fid string) (*Friends, error) {
	return m.FindOneByUserIdFriendUid(ctx, uid, fid)
}

func (m *customFriendsModel) ListByUid(ctx context.Context, uid string) ([]*Friends, error) {
	query := fmt.Sprintf("select %s from %s where `user_id` = ?", friendsRows, m.table)
	var friends []*Friends
	if err := m.QueryRowsNoCacheCtx(ctx, &friends, query, uid); err != nil {
		return nil, err
	}
	return friends, nil
}

func (m *customFriendsModel) InsertsIgnoreDuplicate(ctx context.Context, session sqlx.Session, data ...*Friends) (sql.Result, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var (
		sb   strings.Builder
		args []any
	)
	sb.WriteString(fmt.Sprintf("insert ignore into %s (%s) values ", m.table, friendsRowsExpectAutoSet))
	for i, v := range data {
		sb.WriteString("(?, ?, ?, ?)")
		args = append(args, v.UserId, v.FriendUid, v.Remark, v.AddSource)
		if i != len(data)-1 {
			sb.WriteString(",")
		}
	}
	return session.ExecCtx(ctx, sb.String(), args...)
}
