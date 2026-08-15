package logic

import (
	"context"
	"database/sql"
	"easy-chat/ccg-chat/apps/social/rpc/internal/svc"
	"easy-chat/ccg-chat/apps/social/rpc/social"
	"easy-chat/ccg-chat/apps/social/socialmodels"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/xerr"
	"fmt"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
)

var (
	ErrFriendReqBeforePass   = xerr.NewMsg("好友申请已经通过")
	ErrFriendReqBeforeReject = xerr.NewMsg("好友申请已经拒绝")
)

type FriendPutInHandleLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewFriendPutInHandleLogic(ctx context.Context, svcCtx *svc.ServiceContext) *FriendPutInHandleLogic {
	return &FriendPutInHandleLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

// FriendPutInHandle 处理好友申请
func (l *FriendPutInHandleLogic) FriendPutInHandle(in *social.FriendPutInHandleReq) (*social.FriendPutInHandleResp, error) {
	// 获取好友申请记录
	friendRequest, err := l.svcCtx.FriendRequestsModel.FindOne(l.ctx, uint64(in.FriendReqId))
	if err != nil {
		if errors.Is(err, sqlx.ErrNotFound) {
			return nil, errors.Wrapf(xerr.NewMsg("好友申请记录不存在"), "req: %d err: %v", in.FriendReqId, err)
		}
		return nil, errors.Wrapf(xerr.NewDBErr(), "find friendRequest error, req: %d err: %v", in.FriendReqId, err)
	}

	// 验证是否有处理过
	switch constants.HandlerResult(friendRequest.HandleResult.Int64) {
	case constants.PassHandlerResult:
		return nil, errors.WithStack(ErrFriendReqBeforePass)
	case constants.RefuseHandlerResult:
		return nil, errors.WithStack(ErrFriendReqBeforeReject)
	default:
		fmt.Println("friendRequest.HandleResult.Int64:", friendRequest.HandleResult.Int64)
	}

	// 修改好友申请状态
	friendRequest.HandleResult.Int64 = int64(in.HandleResult)

	// 处理好友申请
	err = l.svcCtx.FriendRequestsModel.Trans(l.ctx, func(ctx context.Context, session sqlx.Session) error {
		if err = l.svcCtx.FriendRequestsModel.Update(l.ctx, session, friendRequest); err != nil {
			fmt.Println("update friendRequest err:", err)
			return errors.Wrapf(xerr.NewDBErr(), "update friendRequest error, req: %v err: %v", friendRequest, err)
		}
		if constants.HandlerResult(in.HandleResult) != constants.PassHandlerResult {
			return nil
		}
		friends := []*socialmodels.Friends{
			{
				UserId:    friendRequest.UserId,
				FriendUid: friendRequest.ReqUid,
				CreatedAt: sql.NullTime{Time: time.Now(), Valid: true},
			},
			{
				UserId:    friendRequest.ReqUid,
				FriendUid: friendRequest.UserId,
				CreatedAt: sql.NullTime{Time: time.Now(), Valid: true},
			},
		}
		_, err = l.svcCtx.FriendsModel.Inserts(l.ctx, session, friends...)
		fmt.Println("friends err:", err)
		if err != nil {
			return errors.Wrapf(xerr.NewDBErr(), "insert friends error, req: %v err: %v", friends, err)
		}
		return nil
	})
	return &social.FriendPutInHandleResp{}, err
}
