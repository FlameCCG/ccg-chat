package group

import (
	"context"

	"easy-chat/ccg-chat/apps/im/rpc/imclient"
	"easy-chat/ccg-chat/apps/social/api/internal/svc"
	"easy-chat/ccg-chat/apps/social/api/internal/types"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/pkg/ctxdata"

	"github.com/zeromicro/go-zero/core/logx"
)

type CreateGroupLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewCreateGroupLogic(ctx context.Context, svcCtx *svc.ServiceContext) *CreateGroupLogic {
	return &CreateGroupLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *CreateGroupLogic) CreateGroup(req *types.GroupCreateReq) (resp *types.GroupCreateResp, err error) {
	uid := ctxdata.GetUId(l.ctx)
	// 创建群
	res, err := l.svcCtx.Social.GroupCreate(l.ctx, &socialclient.GroupCreateReq{
		Name:       req.Name,
		Icon:       req.Icon,
		CreatorUid: uid,
		IsVerify:   req.IsVerify,
	})
	if err != nil || res.Id == "" {
		return nil, err
	}

	// 建立會話（跨服务：MySQL 群已建，Mongo 会话可能失败）。
	// CreateGroupConversation 已幂等（会话存在即成功），有限重试收敛
	// 瞬时故障；重试耗尽仍失败则回滚删群，消除"有群无会话"的不一致。
	if err := l.createGroupConversation(uid, res.Id); err != nil {
		l.rollbackGroupCreate(uid, res.Id, err)
		return nil, err
	}
	return &types.GroupCreateResp{Id: res.Id}, nil
}

func (l *CreateGroupLogic) createGroupConversation(creatorId, groupId string) error {
	return withImRetry(l.Logger, "create group conversation "+groupId, func() error {
		_, err := l.svcCtx.Im.CreateGroupConversation(l.ctx, &imclient.CreateGroupConversationReq{
			GroupId:  groupId,
			CreateId: creatorId,
		})
		return err
	})
}

// rollbackGroupCreate 建群补偿：删除刚创建的群，让客户端可以干净地重试。
// GroupDelete 仅允许删除"创建者自己、无其他成员"的群，误用无害；
// 补偿本身失败时只记录（返回给客户端的仍是原始错误），此时群已建但
// 无会话，需人工介入。
func (l *CreateGroupLogic) rollbackGroupCreate(creatorId, groupId string, cause error) {
	l.Errorf("create group conversation failed after retries, rolling back group %s: %v", groupId, cause)
	if _, err := l.svcCtx.Social.GroupDelete(l.ctx, &socialclient.GroupDeleteReq{
		GroupId:    groupId,
		CreatorUid: creatorId,
	}); err != nil {
		l.Errorf("rollback group create failed, group %s has no conversation, manual cleanup required: %v", groupId, err)
	}
}
