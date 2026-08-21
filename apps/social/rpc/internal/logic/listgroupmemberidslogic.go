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

type ListGroupMemberIDsLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewListGroupMemberIDsLogic(ctx context.Context, svcCtx *svc.ServiceContext) *ListGroupMemberIDsLogic {
	return &ListGroupMemberIDsLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *ListGroupMemberIDsLogic) ListGroupMemberIDs(in *social.ListGroupMemberIDsReq) (*social.ListGroupMemberIDsResp, error) {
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
	_, version, err := membershipState(group)
	if err != nil {
		return nil, status.Error(codes.Internal, "invalid group membership state")
	}
	userIDs, err := l.svcCtx.GroupMembersModel.ListUserIDsByGroupID(l.ctx, in.GetGroupId())
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to list group members")
	}
	return &social.ListGroupMemberIDsResp{UserIds: userIDs, MemberVersion: version}, nil
}
