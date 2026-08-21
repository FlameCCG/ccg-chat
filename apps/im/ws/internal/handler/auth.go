package handler

import (
	"context"
	"net/http"
	"strings"

	"ccg-chat/apps/im/ws/internal/svc"
	"ccg-chat/pkg/ctxdata"

	"github.com/golang-jwt/jwt/v5"
	"github.com/zeromicro/go-zero/core/logx"
)

type JWTAuth struct {
	secret string
	logx.Logger
}

func NewJWTAuth(svc *svc.ServiceContext) *JWTAuth {
	return &JWTAuth{
		secret: svc.Config.JwtAuth.AccessSecret,
		Logger: logx.WithContext(context.Background()),
	}
}

func (J *JWTAuth) Auth(w http.ResponseWriter, r *http.Request) bool {
	claims, err := parseBearerToken(r, J.secret)
	if err != nil {
		J.Errorf("parse token error: %v", err)
		return false
	}
	uid, _ := claims[ctxdata.Identify].(string)
	if uid == "" {
		J.Infof("token missing uid claim")
		return false
	}
	*r = *r.WithContext(context.WithValue(r.Context(), ctxdata.Identify, uid))
	return true
}

func (J *JWTAuth) UserId(r *http.Request) string {
	return ctxdata.GetUId(r.Context())
}

// parseBearerToken 解析 Authorization: Bearer <token> 中的 HS256 令牌。
// 提取规则与 go-zero rest 的 token 解析保持一致：Bearer 前缀大小写不敏感，
// 缺失前缀时整个头值视作令牌。
func parseBearerToken(r *http.Request, secret string) (jwt.MapClaims, error) {
	tok := r.Header.Get("Authorization")
	if tok == "" {
		tok = r.Header.Get("token")
	}
	if tok == "" {
		tok = r.URL.Query().Get("token")
	}
	if len(tok) > 6 && strings.EqualFold(tok[0:7], "bearer ") {
		tok = tok[7:]
	}
	claims := jwt.MapClaims{}
	_, err := jwt.ParseWithClaims(tok, claims, func(t *jwt.Token) (any, error) {
		// 令牌均由 ctxdata 以 HS256 签发，只接受 HMAC 系签名，
		// 拒绝 algorithm confusion 攻击。
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, jwt.ErrSignatureInvalid
		}
		return []byte(secret), nil
	})
	if err != nil {
		return nil, err
	}
	return claims, nil
}
