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

type GetGroupMemberVersionLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewGetGroupMemberVersionLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GetGroupMemberVersionLogic {
	return &GetGroupMemberVersionLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *GetGroupMemberVersionLogic) GetGroupMemberVersion(in *social.GetGroupMemberVersionReq) (*social.GetGroupMemberVersionResp, error) {
	if in.GetGroupId() == "" {
		return nil, status.Error(codes.InvalidArgument, "groupId is required")
	}
	group, err := l.svcCtx.GroupsModel.FindOne(l.ctx, in.GetGroupId())
	if errors.Is(err, socialmodels.ErrNotFound) {
		return nil, status.Error(codes.NotFound, "group not found")
	}
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to load group")
	}
	count, version, err := membershipState(group)
	if err != nil {
		return nil, status.Error(codes.Internal, "invalid group membership state")
	}
	return &social.GetGroupMemberVersionResp{MemberVersion: version, MemberCount: count}, nil
}
