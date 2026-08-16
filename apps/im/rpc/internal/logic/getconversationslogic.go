package logic

import (
	"context"
	"math"

	"easy-chat/ccg-chat/apps/im/immodels"
	"easy-chat/ccg-chat/pkg/xerr"
	"github.com/pkg/errors"

	"easy-chat/ccg-chat/apps/im/rpc/im"
	"easy-chat/ccg-chat/apps/im/rpc/internal/svc"

	"github.com/zeromicro/go-zero/core/logx"
)

type GetConversationsLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewGetConversationsLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GetConversationsLogic {
	return &GetConversationsLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

// 获取会话
func (l *GetConversationsLogic) GetConversations(in *im.GetConversationsReq) (*im.GetConversationsResp, error) {
	rows, err := l.svcCtx.ConversationsModel.ListByUserId(l.ctx, in.UserId)
	if err != nil {
		return nil, errors.Wrapf(xerr.NewDBErr(), "GetConversations ListByUserId err: %v,req: %v", err, in.UserId)
	}

	res := &im.GetConversationsResp{
		ConversationList: make(map[string]*im.Conversation, len(rows)),
	}
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		if row == nil || row.ConversationId == "" {
			continue
		}
		res.ConversationList[row.ConversationId] = userConversationToRPC(row)
		ids = append(ids, row.ConversationId)
	}
	if len(ids) == 0 {
		return res, nil
	}

	// 根据会话列表，查询具体的会话
	conversations, err := l.svcCtx.ConversationModel.ListByConversationIds(l.ctx, ids)
	if err != nil {
		return nil, errors.Wrapf(xerr.NewDBErr(), "GetConversations ListByConversationIds err: %v,req: %v", err, in.UserId)
	}
	// 计算是否存在未读消息
	for _, conversation := range conversations {
		item, ok := res.ConversationList[conversation.ConversationId]
		if !ok {
			continue
		}
		readTotal := int64(item.Total)
		conversationTotal := int64(conversation.Total)
		if readTotal < conversationTotal {
			// 有新的消息
			item.Total = clampInt32(conversationTotal)
			// 有多少未读
			item.ToRead = clampInt32(conversationTotal - readTotal)
			// 更改当前会话为显示状态
			item.IsShow = true
		}
	}
	return res, nil
}

func userConversationToRPC(row *immodels.UserConversation) *im.Conversation {
	conversation := &im.Conversation{
		ConversationId: row.ConversationId,
		ChatType:       int32(row.ChatType),
		IsShow:         row.IsShow,
		Seq:            row.Seq,
		Total:          clampInt32(int64(row.Total)),
	}
	if row.Msg != nil {
		conversation.Msg = &im.ChatLog{
			Id:             row.Msg.ID.Hex(),
			ConversationId: row.Msg.ConversationId,
			SendId:         row.Msg.SendId,
			RecvId:         row.Msg.RecvId,
			MsgType:        int32(row.Msg.MsgType),
			MsgContent:     row.Msg.MsgContent,
			ChatType:       int32(row.Msg.ChatType),
			SendTime:       row.Msg.SendTime,
			ReadUsers:      row.Msg.ReadUsers,
		}
	}
	return conversation
}

func clampInt32(value int64) int32 {
	switch {
	case value > math.MaxInt32:
		return math.MaxInt32
	case value < math.MinInt32:
		return math.MinInt32
	default:
		return int32(value)
	}
}
