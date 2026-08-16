package group

import (
	"context"
	"easy-chat/ccg-chat/apps/im/rpc/imclient"
	"easy-chat/ccg-chat/apps/social/api/internal/svc"
	"easy-chat/ccg-chat/apps/social/api/internal/types"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/ctxdata"
	"github.com/zeromicro/go-zero/core/logx"
)

type GroupPutInLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewGroupPutInLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GroupPutInLogic {
	return &GroupPutInLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

// GroupPutIn 加入群组
func (l *GroupPutInLogic) GroupPutIn(req *types.GroupPutInReq) (resp *types.GroupPutInResp, err error) {
	uid := ctxdata.GetUId(l.ctx)
	res, err := l.svcCtx.Social.GroupPutin(l.ctx, &socialclient.GroupPutinReq{
		GroupId:    req.GroupId,
		ReqId:      uid,
		ReqMsg:     req.ReqMsg,
		ReqTime:    req.ReqTime,
		JoinSource: int32(req.JoinSource), // 1: 被别人邀请 2: 自己主动申请
	})
	if err != nil || res.GroupId == "" {
		return
	}
	// 成员已入群（MySQL 已提交），会话建立必须幂等 + 有限重试；
	// 最终失败返回错误，客户端重试本接口即可补齐会话（GroupPutin 幂等）。
	err = withImRetry(l.Logger, "setup user conversation group "+res.GroupId, func() error {
		_, err := l.svcCtx.Im.SetUpUserConversation(l.ctx, &imclient.SetUpUserConversationReq{
			SendId:   uid,
			RecvId:   res.GroupId,
			ChatType: int32(constants.GroupChatType),
		})
		return err
	})
	return
}
