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

type GroupPutInHandleLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewGroupPutInHandleLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GroupPutInHandleLogic {
	return &GroupPutInHandleLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

// GroupPutInHandle 处理入群请求
func (l *GroupPutInHandleLogic) GroupPutInHandle(req *types.GroupPutInHandleReq) (resp *types.GroupPutInHandleResp, err error) {
	uid := ctxdata.GetUId(l.ctx)

	res, err := l.svcCtx.Social.GroupPutInHandle(l.ctx, &socialclient.GroupPutInHandleReq{
		GroupReqId:   req.GroupReqId,
		GroupId:      req.GroupId,
		HandleUid:    uid,
		HandleResult: req.HandleResult,
	})
	if err != nil || res.GroupId == "" {
		return nil, err
	}
	if constants.HandlerResult(req.HandleResult) == constants.PassHandlerResult && res.ReqId != "" {
		// 成员已入群（MySQL 已提交），会话建立必须幂等 + 有限重试；
		// 最终失败返回错误，客户端重试本接口即可补齐会话（审批已通过时幂等）。
		if err = withImRetry(l.Logger, "setup user conversation group "+res.GroupId, func() error {
			_, err := l.svcCtx.Im.SetUpUserConversation(l.ctx, &imclient.SetUpUserConversationReq{
				SendId:   res.ReqId,
				RecvId:   res.GroupId,
				ChatType: int32(constants.GroupChatType),
			})
			return err
		}); err != nil {
			return nil, err
		}
	}
	return &types.GroupPutInHandleResp{}, nil
}
