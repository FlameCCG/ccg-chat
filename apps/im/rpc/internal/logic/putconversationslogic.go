package logic

import (
	"context"

	"easy-chat/ccg-chat/apps/im/immodels"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/xerr"
	"github.com/pkg/errors"

	"easy-chat/ccg-chat/apps/im/rpc/im"
	"easy-chat/ccg-chat/apps/im/rpc/internal/svc"

	"github.com/zeromicro/go-zero/core/logx"
)

type PutConversationsLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewPutConversationsLogic(ctx context.Context, svcCtx *svc.ServiceContext) *PutConversationsLogic {
	return &PutConversationsLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

// 更新会话（已读进度上报）
func (l *PutConversationsLogic) PutConversations(in *im.PutConversationsReq) (*im.PutConversationsResp, error) {
	// 已读增量逐条原子累加（$inc），其余展示字段 $set 覆盖。
	// 旧实现读取整文档、内存中计算 Read+旧 Total 后整文档写回，
	// 与并发的建会话/已读上报相互覆盖。
	convs := make([]*immodels.Conversation, 0, len(in.ConversationList))
	for id, conversation := range in.ConversationList {
		// map 的 key 即会话 ID，与建会话路径的存储键保持一致
		if id == "" {
			continue
		}
		convs = append(convs, &immodels.Conversation{
			ConversationId: id,
			ChatType:       constants.ChatType(conversation.ChatType),
			IsShow:         conversation.IsShow,
			Seq:            conversation.Seq,
			Total:          int(conversation.Read), // 本次上报的已读增量
		})
	}
	if len(convs) == 0 {
		return &im.PutConversationsResp{}, nil
	}
	if err := l.svcCtx.ConversationsModel.UpdateConversations(l.ctx, in.UserId, convs); err != nil {
		return nil, errors.Wrapf(xerr.NewDBErr(), "PutConversations UpdateConversations err: %v,req: %v", err, in.UserId)
	}
	return &im.PutConversationsResp{}, nil
}
