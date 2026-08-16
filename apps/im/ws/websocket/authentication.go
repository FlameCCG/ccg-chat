package websocket

import (
	"net/http"
)

type Authentication interface {
	Auth(w http.ResponseWriter, r *http.Request) bool
	UserId(r *http.Request) string
}

// authentication 是默认实现，作为未显式配置认证时的兜底。
// 它必须 fail-closed：拒绝所有连接、不产生任何身份。历史上它信任
// ?userId= 查询参数且恒真，导致仅需默认认证即可冒充任意用户收发消息。
// 需要真实认证时请通过 WithServerAuthentication 注入（如 JWT 认证）。
type authentication struct{}

func (*authentication) Auth(w http.ResponseWriter, r *http.Request) bool {
	return false
}

func (*authentication) UserId(r *http.Request) string {
	return ""
}
