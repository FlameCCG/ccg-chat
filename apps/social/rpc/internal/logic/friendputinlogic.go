package logic

import (
	"context"
	"database/sql"
	"easy-chat/ccg-chat/apps/social/socialmodels"
	"easy-chat/ccg-chat/apps/user/models"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/xerr"
	"github.com/pkg/errors"
	"time"

	"easy-chat/ccg-chat/apps/social/rpc/internal/svc"
	"easy-chat/ccg-chat/apps/social/rpc/social"

	"github.com/zeromicro/go-zero/core/logx"
)

type FriendPutInLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewFriendPutInLogic(ctx context.Context, svcCtx *svc.ServiceContext) *FriendPutInLogic {
	return &FriendPutInLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

// FriendPutIn 申请加好友
func (l *FriendPutInLogic) FriendPutIn(in *social.FriendPutInReq) (*social.FriendPutInResp, error) {
	// 申请人是否和目标用户是好友关系
	friends, err := l.svcCtx.FriendsModel.FriendByUidFid(l.ctx, in.UserId, in.ReqUid)
	if err != nil && !errors.Is(err, models.ErrNotFound) {
		return nil, errors.Wrapf(xerr.NewDBErr(), "find friend by uid and fid error: %v,req: %v", err, in)
	}

	// 已经是好友关系
	if friends != nil {
		return &social.FriendPutInResp{}, nil
	}

	// 申请人是否已经发过好友申请
	friendReq, err := l.svcCtx.FriendRequestsModel.FindByReqUidAndUserId(l.ctx, in.ReqUid, in.UserId)
	if err != nil && !errors.Is(err, models.ErrNotFound) {
		return nil, errors.Wrapf(xerr.NewDBErr(), "find friend request by reqUid and userId error: %v,req: %v", err, in)
	}

	// 已经发过好友申请
	if friendReq != nil {
		return &social.FriendPutInResp{}, nil
	}

	// 创建好友申请记录
	_, err = l.svcCtx.FriendRequestsModel.Insert(l.ctx, &socialmodels.FriendRequests{
		UserId: in.UserId,
		ReqUid: in.ReqUid,
		ReqMsg: sql.NullString{
			Valid:  true,
			String: in.ReqMsg,
		},
		ReqTime: time.Unix(in.ReqTime, 0),
		HandleResult: sql.NullInt64{
			Int64: int64(constants.NoHandlerResult),
			Valid: true,
		},
	})
	if err != nil {
		return nil, errors.Wrapf(xerr.NewDBErr(), "insert friend request error: %v,req: %v", err, in)
	}
	return &social.FriendPutInResp{}, nil
}
