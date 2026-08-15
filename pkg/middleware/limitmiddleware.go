package middleware

import (
	"github.com/zeromicro/go-zero/core/limit"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/rest"
	"net/http"
)

type LimitMiddleware struct {
	redisCfg redis.RedisConf
	*limit.TokenLimiter
}

func NewLimitMiddleware(cfg redis.RedisConf) *LimitMiddleware {
	return &LimitMiddleware{
		redisCfg: cfg,
	}
}

func (l *LimitMiddleware) TokenLimitHandler(rate, burst int) rest.Middleware {
	l.TokenLimiter = limit.NewTokenLimiter(rate, burst, redis.MustNewRedis(l.redisCfg), "REDIS_TOKEN_LIMITER_KEY")
	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if l.TokenLimiter.AllowCtx(r.Context()) {
				next(w, r)
				return
			}
			w.WriteHeader(http.StatusUnauthorized)
		}
	}
}
