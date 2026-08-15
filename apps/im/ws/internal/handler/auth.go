package handler

import (
	"context"
	"net/http"

	"easy-chat/ccg-chat/apps/im/ws/internal/svc"
	"easy-chat/ccg-chat/pkg/ctxdata"

	"github.com/golang-jwt/jwt/v4"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/rest/token"
)

type JWTAuth struct {
	svc    *svc.ServiceContext
	parser *token.TokenParser
	logx.Logger
}

func NewJWTAuth(svc *svc.ServiceContext) *JWTAuth {
	return &JWTAuth{
		svc:    svc,
		parser: token.NewTokenParser(),
		Logger: logx.WithContext(context.Background()),
	}
}

func (J *JWTAuth) Auth(w http.ResponseWriter, r *http.Request) bool {
	parseToken, err := J.parser.ParseToken(r, J.svc.Config.JwtAuth.AccessSecret, "")
	if err != nil {
		J.Errorf("parse token error: %v", err)
		return false
	}
	if !parseToken.Valid {
		J.Infof("invalid token")
		return false
	}
	claims, ok := parseToken.Claims.(jwt.MapClaims)
	if !ok {
		J.Infof("invalid token claims type")
		return false
	}
	uid, _ := claims["uid"].(string)
	if uid == "" {
		J.Infof("token missing uid claim")
		return false
	}
	*r = *r.WithContext(context.WithValue(r.Context(), ctxdata.Identify, uid))
	J.Infof("websocket authenticated")
	return true
}

func (J *JWTAuth) UserId(r *http.Request) string {
	return ctxdata.GetUId(r.Context())
}
