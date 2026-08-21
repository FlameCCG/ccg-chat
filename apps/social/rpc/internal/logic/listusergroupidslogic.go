package logic

import (
	"context"
	"errors"

	"ccg-chat/apps/social/rpc/internal/svc"
	"ccg-chat/apps/social/rpc/social"
	"ccg-chat/apps/social/socialmodels"

	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ListUserGroupIDsLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewListUserGroupIDsLogic(ctx context.Context, svcCtx *svc.ServiceContext) *ListUserGroupIDsLogic {
	return &ListUserGroupIDsLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *ListUserGroupIDsLogic) ListUserGroupIDs(in *social.ListUserGroupIDsReq) (*social.ListUserGroupIDsResp, error) {
	if in.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "userId is required")
	}
	groupIDs, err := l.svcCtx.GroupMembersModel.ListGroupIDsByUserID(l.ctx, in.GetUserId())
	if err != nil {
		if errors.Is(err, socialmodels.ErrNotFound) {
			return &social.ListUserGroupIDsResp{GroupIds: []string{}}, nil
		}
		return nil, status.Error(codes.Internal, "failed to list user groups")
	}
	return &social.ListUserGroupIDsResp{GroupIds: groupIDs}, nil
}
