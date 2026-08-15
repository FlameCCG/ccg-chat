package handler

import (
	"context"
	"easy-chat/ccg-chat/apps/im/ws/internal/svc"
	"easy-chat/ccg-chat/pkg/ctxdata"
	"fmt"
	"github.com/golang-jwt/jwt/v4"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/rest/token"
	"net/http"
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
	fmt.Println("Auth")
	parseToken, err := J.parser.ParseToken(r, J.svc.Config.JwtAuth.AccessSecret, "")
	if err != nil {
		J.Errorf("parse parseToken error: %v", err)
		return false
	}
	if !parseToken.Valid {
		return false
	}
	claims, ok := parseToken.Claims.(jwt.MapClaims)
	if !ok {
		return false
	}
	fmt.Println("claims['uid']", claims["uid"])
	*r = *r.WithContext(context.WithValue(r.Context(), ctxdata.Identify, claims["uid"]))
	return true
}

func (J *JWTAuth) UserId(r *http.Request) string {
	return ctxdata.GetUId(r.Context())
}
