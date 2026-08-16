package logic

import (
	"context"
	"database/sql"
	"time"

	"easy-chat/ccg-chat/apps/social/rpc/internal/svc"
	"easy-chat/ccg-chat/apps/social/rpc/social"
	"easy-chat/ccg-chat/apps/social/socialmodels"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/xerr"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/stores/sqlx"

	"github.com/zeromicro/go-zero/core/logx"
)

var (
	ErrFriendReqBeforePass   = xerr.NewConflictErr("好友申请已经通过")
	ErrFriendReqBeforeReject = xerr.NewConflictErr("好友申请已经拒绝")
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
	if in.UserId == "" {
		return nil, errors.Wrapf(xerr.NewUnauthorizedErr("缺少审批人身份"), "empty userId for friend request %d", in.FriendReqId)
	}

	friendRequest, err := l.svcCtx.FriendRequestsModel.FindOne(l.ctx, uint64(in.FriendReqId))
	if err != nil {
		if errors.Is(err, sqlx.ErrNotFound) || errors.Is(err, socialmodels.ErrNotFound) {
			return nil, errors.Wrapf(xerr.NewNotFoundErr("好友申请记录不存在"), "req: %d err: %v", in.FriendReqId, err)
		}
		return nil, errors.Wrapf(xerr.NewDBErr(), "find friendRequest error, req: %d err: %v", in.FriendReqId, err)
	}

	// The operator must be the recipient. The previous `!= ""` guard is gone.
	if friendRequest.UserId != in.UserId {
		return nil, errors.Wrapf(xerr.NewForbiddenErr("无权处理他人的好友申请"),
			"operator %s is not target user %s", in.UserId, friendRequest.UserId)
	}

	// All identity/status/result checks in one pure, testable function.
	if err := validateFriendHandleRequest(in, friendRequest); err != nil {
		// Idempotent success for clients retrying after the commit succeeded
		// and the response was lost.
		if xerr.CodeFromError(err) == xerr.ConflictError &&
			constants.HandlerResult(friendRequest.HandleResult.Int64) == constants.PassHandlerResult &&
			constants.HandlerResult(in.HandleResult) == constants.PassHandlerResult {
			return &social.FriendPutInHandleResp{}, nil
		}
		return nil, err
	}

	now := time.Now()
	handledAt := sql.NullTime{Time: now, Valid: true}
	var handleMsg sql.NullString

	err = l.svcCtx.FriendRequestsModel.Trans(l.ctx, func(ctx context.Context, session sqlx.Session) error {
		// Conditional pending -> target transition inside the transaction. If
		// a concurrent request changed the state first, affected is false and
		// no friend rows are inserted.
		affected, err := l.svcCtx.FriendRequestsModel.UpdateHandleResult(
			ctx, session, uint64(in.FriendReqId), int64(constants.NoHandlerResult),
			int64(in.HandleResult), handleMsg, handledAt)
		if err != nil {
			return errors.Wrapf(xerr.NewDBErr(), "update friendRequest error, req: %d err: %v", in.FriendReqId, err)
		}
		if !affected {
			return errors.WithStack(ErrFriendReqBeforePass)
		}
		if constants.HandlerResult(in.HandleResult) != constants.PassHandlerResult {
			return nil
		}

		friends := []*socialmodels.Friends{
			{
				UserId:    friendRequest.UserId,
				FriendUid: friendRequest.ReqUid,
				CreatedAt: sql.NullTime{Time: now, Valid: true},
			},
			{
				UserId:    friendRequest.ReqUid,
				FriendUid: friendRequest.UserId,
				CreatedAt: sql.NullTime{Time: now, Valid: true},
			},
		}
		// 幂等插入：并发场景下对方可能刚通过反向申请（自动互通过）插入过
		// 相同的好友行，纯 INSERT 会撞唯一键让整个事务回滚。
		if _, err = l.svcCtx.FriendsModel.InsertsIgnoreDuplicate(ctx, session, friends...); err != nil {
			return errors.Wrapf(xerr.NewDBErr(), "insert friends error, req: %d err: %v", in.FriendReqId, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &social.FriendPutInHandleResp{}, nil
}
