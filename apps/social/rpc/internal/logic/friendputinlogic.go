package logic

import (
	"context"
	"database/sql"
	"easy-chat/ccg-chat/apps/social/socialmodels"
	"easy-chat/ccg-chat/apps/user/models"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/xerr"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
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
// 语义约定：in.UserId 为被申请人（处理人），in.ReqUid 为申请人；
// 落库为 friend_requests.user_id = 被申请人，req_uid = 申请人。
func (l *FriendPutInLogic) FriendPutIn(in *social.FriendPutInReq) (*social.FriendPutInResp, error) {
	// 申请人是否和目标用户是好友关系
	friends, err := l.svcCtx.FriendsModel.FriendByUidFid(l.ctx, in.ReqUid, in.UserId)
	if err != nil && !errors.Is(err, models.ErrNotFound) {
		return nil, errors.Wrapf(xerr.NewDBErr(), "find friend by uid and fid error: %v,req: %v", err, in)
	}

	// 已经是好友关系
	if friends != nil {
		return &social.FriendPutInResp{}, nil
	}

	// 申请人是否已经发过待处理的好友申请（已拒绝的不算，可重新发起）
	friendReq, err := l.svcCtx.FriendRequestsModel.FindByReqUidAndUserId(l.ctx, in.ReqUid, in.UserId)
	if err != nil && !errors.Is(err, models.ErrNotFound) {
		return nil, errors.Wrapf(xerr.NewDBErr(), "find friend request by reqUid and userId error: %v,req: %v", err, in)
	}

	// 已经发过好友申请
	if friendReq != nil {
		return &social.FriendPutInResp{}, nil
	}

	// 对方也曾向申请人发过待处理的申请：直接相互通过，避免双向申请卡死
	accepted, err := l.acceptReverseRequest(in)
	if err != nil {
		return nil, err
	}
	// 反向申请已被通过：双方此刻就是好友，不能再插入一条待处理的正向申请。
	// 否则会留下一条悬挂申请，被申请人之后"通过"它会重复插入好友关系。
	if accepted {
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

// acceptReverseRequest 检查"被申请人 -> 申请人"方向是否存在待处理申请，
// 存在则在同一事务中通过它并建立双向好友关系。返回 true 表示双方现在已是
// 好友（本次通过，或并发处理方刚刚通过），调用方应跳过后续的正向建申请。
// 未找到反向申请时是 no-op，返回 false。
func (l *FriendPutInLogic) acceptReverseRequest(in *social.FriendPutInReq) (bool, error) {
	// 反向申请：user_id = 申请人，req_uid = 被申请人
	reverse, err := l.svcCtx.FriendRequestsModel.FindByReqUidAndUserId(l.ctx, in.UserId, in.ReqUid)
	if err != nil {
		if errors.Is(err, models.ErrNotFound) {
			return false, nil
		}
		return false, errors.Wrapf(xerr.NewDBErr(), "find reverse friend request error: %v,req: %v", err, in)
	}
	if reverse == nil {
		return false, nil
	}

	now := time.Now()
	accepted := false
	err = l.svcCtx.FriendRequestsModel.Trans(l.ctx, func(ctx context.Context, session sqlx.Session) error {
		// 条件更新 pending -> pass，并发下被抢先处理则 affected 为 false
		affected, err := l.svcCtx.FriendRequestsModel.UpdateHandleResult(
			ctx, session, reverse.Id,
			int64(constants.NoHandlerResult), int64(constants.PassHandlerResult),
			sql.NullString{}, sql.NullTime{Time: now, Valid: true})
		if err != nil {
			return errors.Wrapf(xerr.NewDBErr(), "update reverse friendRequest error, id: %d err: %v", reverse.Id, err)
		}
		if !affected {
			return nil
		}
		accepted = true
		friends := []*socialmodels.Friends{
			{
				UserId:    reverse.UserId,
				FriendUid: reverse.ReqUid,
				CreatedAt: sql.NullTime{Time: now, Valid: true},
			},
			{
				UserId:    reverse.ReqUid,
				FriendUid: reverse.UserId,
				CreatedAt: sql.NullTime{Time: now, Valid: true},
			},
		}
		// 幂等插入：并发场景下对方可能刚通过正向申请插入过相同的好友行
		if _, err = l.svcCtx.FriendsModel.InsertsIgnoreDuplicate(ctx, session, friends...); err != nil {
			return errors.Wrapf(xerr.NewDBErr(), "insert friends error, id: %d err: %v", reverse.Id, err)
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	if !accepted {
		// 并发下申请已被处理：已通过说明双方已是好友，跳过建申请；
		// 已拒绝则继续走正向建申请，让申请人可以重新发起。
		latest, err := l.svcCtx.FriendRequestsModel.FindOne(l.ctx, reverse.Id)
		if err == nil && constants.HandlerResult(latest.HandleResult.Int64) == constants.PassHandlerResult {
			return true, nil
		}
	}
	return accepted, nil
}
