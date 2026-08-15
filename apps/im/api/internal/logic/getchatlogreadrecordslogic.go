package logic

import (
	"context"
	"errors"

	"easy-chat/ccg-chat/apps/im/api/internal/svc"
	"easy-chat/ccg-chat/apps/im/api/internal/types"
	"easy-chat/ccg-chat/apps/im/rpc/im"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/apps/user/rpc/user"
	"easy-chat/ccg-chat/pkg/bitmap"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/ctxdata"

	"github.com/zeromicro/go-zero/core/logx"
)

type GetChatLogReadRecordsLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewGetChatLogReadRecordsLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GetChatLogReadRecordsLogic {
	return &GetChatLogReadRecordsLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *GetChatLogReadRecordsLogic) GetChatLogReadRecords(req *types.GetChatLogReadRecordsReq) (resp *types.GetChatLogReadRecordsResp, err error) {
	uid := ctxdata.GetUId(l.ctx)
	if uid == "" {
		return nil, errors.New("用户未登录或身份凭证无效")
	}

	chatlogs, err := l.svcCtx.Im.GetChatLog(l.ctx, &im.GetChatLogReq{
		MsgId: req.MsgId,
	})
	if err != nil || len(chatlogs.List) == 0 {
		return nil, errors.New("消息不存在或无权访问")
	}
	var (
		chatlog = chatlogs.List[0]
		reads   = []string{chatlog.SendId}
		unreads []string
		ids     []string
	)

	// 校验当前用户是否有权访问该消息的已读记录
	switch constants.ChatType(chatlog.ChatType) {
	case constants.SingleChatType:
		if uid != chatlog.SendId && uid != chatlog.RecvId {
			return nil, errors.New("消息不存在或无权访问")
		}
		if bitmap.IsBitmapEmpty(chatlog.ReadRecords) {
			unreads = []string{chatlog.RecvId}
		} else {
			reads = append(reads, chatlog.RecvId)
		}
		ids = []string{chatlog.RecvId, chatlog.SendId}
	case constants.GroupChatType:
		groupUsers, err := l.svcCtx.Social.GroupUsers(l.ctx,
			&socialclient.GroupUsersReq{
				GroupId: chatlog.RecvId,
			},
		)
		if err != nil {
			return nil, errors.New("消息不存在或无权访问")
		}
		var isMember bool
		for _, member := range groupUsers.List {
			if member.UserId == uid {
				isMember = true
				break
			}
		}
		if !isMember {
			return nil, errors.New("消息不存在或无权访问")
		}
		bitmaps := bitmap.Load(chatlog.ReadRecords)
		for _, members := range groupUsers.List {
			ids = append(ids, members.UserId)

			if members.UserId == chatlog.SendId {
				continue
			}

			if bitmaps.IsSet(members.UserId) {
				reads = append(reads, members.UserId)
			} else {
				unreads = append(unreads, members.UserId)
			}
		}
	}
	userEntity, err := l.svcCtx.User.FindUser(l.ctx, &user.FindUserReq{
		Ids: ids,
	})
	if err != nil {
		return nil, err
	}

	userEntitySet := make(map[string]*user.UserEntity, len(userEntity.User))
	for i, entity := range userEntity.User {
		userEntitySet[entity.Id] = userEntity.User[i]
	}
	// 设置手机号码
	for i, read := range reads {
		if u := userEntitySet[read]; u != nil {
			reads[i] = u.Phone
		}
	}
	for i, unread := range unreads {
		if u := userEntitySet[unread]; u != nil {
			unreads[i] = u.Phone
		}
	}
	return &types.GetChatLogReadRecordsResp{
		Reads:   reads,
		UnReads: unreads,
	}, nil
}
