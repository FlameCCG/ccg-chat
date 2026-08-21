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

type CheckGroupMemberLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewCheckGroupMemberLogic(ctx context.Context, svcCtx *svc.ServiceContext) *CheckGroupMemberLogic {
	return &CheckGroupMemberLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *CheckGroupMemberLogic) CheckGroupMember(in *social.CheckGroupMemberReq) (*social.CheckGroupMemberResp, error) {
	if in.GetGroupId() == "" || in.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "groupId and userId are required")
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
	_, err = l.svcCtx.GroupMembersModel.FindOneByGroupIdUserId(l.ctx, in.GetGroupId(), in.GetUserId())
	if errors.Is(err, socialmodels.ErrNotFound) {
		return &social.CheckGroupMemberResp{MemberVersion: version}, nil
	}
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to check group member")
	}
	return &social.CheckGroupMemberResp{IsMember: true, MemberVersion: version}, nil
}
