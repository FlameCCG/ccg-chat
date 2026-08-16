package user

import (
	"context"
	"regexp"
	"strings"

	"easy-chat/ccg-chat/apps/user/api/internal/svc"
	"easy-chat/ccg-chat/apps/user/api/internal/types"
	"easy-chat/ccg-chat/apps/user/rpc/userclient"

	"github.com/zeromicro/go-zero/core/logx"
)

var (
	phoneRegex = regexp.MustCompile(`^1[3-9]\d{9}$`)
)

type SearchLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

// 搜索用户
func NewSearchLogic(ctx context.Context, svcCtx *svc.ServiceContext) *SearchLogic {
	return &SearchLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *SearchLogic) Search(req *types.UserSearchReq) (resp *types.UserSearchResp, err error) {
	query := strings.TrimSpace(req.Query)
	if query == "" {
		return &types.UserSearchResp{
			List: []types.UserPublicInfo{},
		}, nil
	}

	rpcReq := &userclient.FindUserReq{}
	if phoneRegex.MatchString(query) {
		rpcReq.Phone = query
	} else if strings.HasPrefix(query, "0x") || strings.HasPrefix(query, "0X") {
		rpcReq.Ids = []string{query}
	} else {
		rpcReq.Name = query
	}

	findResp, err := l.svcCtx.User.FindUser(l.ctx, rpcReq)
	if err != nil {
		return nil, err
	}

	list := make([]types.UserPublicInfo, 0, len(findResp.User))
	for _, u := range findResp.User {
		if u == nil {
			continue
		}
		list = append(list, types.UserPublicInfo{
			Id:       u.Id,
			Nickname: u.Nickname,
			Avatar:   u.Avatar,
			Sex:      byte(u.Sex),
		})
	}

	return &types.UserSearchResp{
		List: list,
	}, nil
}
