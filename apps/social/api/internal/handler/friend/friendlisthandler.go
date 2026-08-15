package friend

import (
	"easy-chat/ccg-chat/apps/social/api/internal/logic/friend"
	"easy-chat/ccg-chat/apps/social/api/internal/svc"
	"easy-chat/ccg-chat/apps/social/api/internal/types"
	"github.com/zeromicro/go-zero/rest/httpx"
	"net/http"
)

func FriendListHandler(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req types.FriendListReq
		if err := httpx.Parse(r, &req); err != nil {
			httpx.Error(w, err)
			return
		}

		l := friend.NewFriendListLogic(r.Context(), svcCtx)
		resp, err := l.FriendList(&req)
		if err != nil {
			httpx.Error(w, err)
		} else {
			httpx.OkJson(w, resp)
		}
	}
}
