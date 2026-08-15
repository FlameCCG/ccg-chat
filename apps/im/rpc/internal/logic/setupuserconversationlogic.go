package logic

import (
	"context"
	"easy-chat/ccg-chat/apps/im/immodels"
	"easy-chat/ccg-chat/apps/im/rpc/im"
	"easy-chat/ccg-chat/apps/im/rpc/internal/svc"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/wuid"
	"easy-chat/ccg-chat/pkg/xerr"
	"github.com/pkg/errors"
	"go.mongodb.org/mongo-driver/bson/primitive"

	"github.com/zeromicro/go-zero/core/logx"
)

type SetUpUserConversationLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewSetUpUserConversationLogic(ctx context.Context, svcCtx *svc.ServiceContext) *SetUpUserConversationLogic {
	return &SetUpUserConversationLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

// 建立会话: 群聊, 私聊
func (l *SetUpUserConversationLogic) SetUpUserConversation(in *im.SetUpUserConversationReq) (*im.SetUpUserConversationResp, error) {

	switch constants.ChatType(in.ChatType) {
	case constants.SingleChatType:
		// 生成会话的id
		coversationId := wuid.CombineId(in.SendId, in.RecvId)
		// 验证过是否建立过会话
		conversation, err := l.svcCtx.ConversationModel.FindOne(l.ctx, coversationId)
		if err != nil {
			if errors.Is(err, immodels.ErrNotFound) {
				// 建立会话
				err = l.svcCtx.ConversationModel.Insert(l.ctx, &immodels.Conversation{
					ConversationId: coversationId,
					ChatType:       constants.SingleChatType,
				})
				if err != nil {
					return nil, errors.Wrapf(xerr.NewDBErr(),
						"SetUpUserConversationLogic.SetUpUserConversation Insert conversation error: %v,req:%v", err, in)
				}
			} else {
				return nil, errors.Wrapf(xerr.NewDBErr(),
					"SetUpUserConversationLogic.SetUpUserConversation FindOne conversation error: %v,req:%v", err, in)
			}
		} else if conversation != nil {
			return &im.SetUpUserConversationResp{}, nil
		}
		// 建立用户的会话记录
		err = l.setUpUserConversation(coversationId, in.SendId, in.RecvId, constants.SingleChatType, true)
		if err != nil {
			return nil, err
		}
		err = l.setUpUserConversation(coversationId, in.RecvId, in.SendId, constants.SingleChatType, false)
		if err != nil {
			return nil, err
		}
	case constants.GroupChatType:
		err := l.setUpUserConversation(in.RecvId, in.SendId, in.RecvId, constants.GroupChatType, true)
		if err != nil {
			return nil, err
		}
	}
	return &im.SetUpUserConversationResp{}, nil
}

// 建立用户的会话记录
func (l *SetUpUserConversationLogic) setUpUserConversation(conversationId, userId, recvId string,
	chatType constants.ChatType, isShow bool) error {
	conversations, err := l.svcCtx.ConversationsModel.FindByUserId(l.ctx, userId)
	if errors.Is(err, immodels.ErrNotFound) {
		conversations = &immodels.Conversations{
			ID:               primitive.NewObjectID(),
			UserId:           userId,
			ConversationList: make(map[string]*immodels.Conversation),
		}
	} else if err != nil {
		return errors.Wrapf(xerr.NewDBErr(),
			"SetUpUserConversationLogic.setUpUserConversation FindByUserId conversations error: %v,req: %v", err, userId)
	}

	// 判断是否已经存在会话记录
	if _, ok := conversations.ConversationList[conversationId]; ok {
		return nil
	}

	// 添加会话记录
	conversations.ConversationList[conversationId] = &immodels.Conversation{
		ConversationId: conversationId,
		ChatType:       chatType,
		IsShow:         isShow,
	}
	// 更新会话列表
	_, err = l.svcCtx.ConversationsModel.Update(l.ctx, conversations)
	if err != nil {
		return errors.Wrapf(xerr.NewDBErr(),
			"SetUpUserConversationLogic.setUpUserConversation Insert conversations error: %v,req: %v", err, userId)
	}
	return nil
}
