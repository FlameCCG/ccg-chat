package logic

import (
	"context"
	"easy-chat/ccg-chat/pkg/xerr"
	
	"github.com/jinzhu/copier"
	"github.com/pkg/errors"

	"easy-chat/ccg-chat/apps/social/rpc/internal/svc"
	"easy-chat/ccg-chat/apps/social/rpc/social"

	"github.com/zeromicro/go-zero/core/logx"
)

type FriendListLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewFriendListLogic(ctx context.Context, svcCtx *svc.ServiceContext) *FriendListLogic {
	return &FriendListLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *FriendListLogic) FriendList(in *social.FriendListReq) (*social.FriendListResp, error) {

	friendsList, err := l.svcCtx.FriendsModel.ListByUid(l.ctx, in.UserId)
	if err != nil {
		return nil, errors.Wrapf(xerr.NewDBErr(), "ListByUid error: %v,request: %v", err, in.UserId)
	}
	var resp []*social.Friends
	_ = copier.Copy(&resp, &friendsList)
	return &social.FriendListResp{
		List: resp,
	}, nil
}
