package middleware

import (
	"net"
	"net/http"
	"sync"

	"easy-chat/ccg-chat/pkg/ctxdata"
	"github.com/zeromicro/go-zero/core/limit"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/rest"
)

// maxLimiters 限制 "路由+身份" 维度的令牌桶数量。该 map 按 key 无限增长
// 会随用户量缓慢泄漏内存（以及 Redis 中的 Lua 限流键）；到达上限后随机
// 淘汰一个旧桶，被淘汰的桶在下次请求时会按需重建。
const maxLimiters = 65536

type LimitMiddleware struct {
	redisCfg redis.RedisConf
	store    *redis.Redis

	mu       sync.Mutex
	rate     int
	burst    int
	limiters map[string]*limit.TokenLimiter
}

func NewLimitMiddleware(cfg redis.RedisConf) *LimitMiddleware {
	return &LimitMiddleware{
		redisCfg: cfg,
		limiters: make(map[string]*limit.TokenLimiter),
	}
}

// TokenLimitHandler creates one token bucket per "user/IP + route". Requests
// from different users/routes no longer share a global bucket and the shared
// TokenLimiter field is never overwritten concurrently.
func (l *LimitMiddleware) TokenLimitHandler(rate, burst int) rest.Middleware {
	if rate <= 0 {
		rate = 100
	}
	if burst <= 0 {
		burst = 500
	}
	l.mu.Lock()
	l.rate, l.burst = rate, burst
	if l.store == nil {
		l.store = redis.MustNewRedis(l.redisCfg)
	}
	l.mu.Unlock()

	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			key := bucketKey(r)
			limiter := l.limiterFor(key)
			if limiter.AllowCtx(r.Context()) {
				next(w, r)
				return
			}
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
		}
	}
}

func (l *LimitMiddleware) limiterFor(key string) *limit.TokenLimiter {
	l.mu.Lock()
	defer l.mu.Unlock()
	if limiter, ok := l.limiters[key]; ok {
		return limiter
	}
	// 容量已满：随机淘汰一个旧桶为新桶腾位置。Go 的 map 遍历顺序是
	// 随机的，等价于简单的随机替换，保证内存有界。
	if len(l.limiters) >= maxLimiters {
		for oldKey := range l.limiters {
			delete(l.limiters, oldKey)
			break
		}
	}
	limiter := limit.NewTokenLimiter(l.rate, l.burst, l.store, key)
	l.limiters[key] = limiter
	return limiter
}

// bucketKey prefers the authenticated JWT uid and falls back to the socket
// peer address. X-Forwarded-For / X-Real-IP are deliberately not trusted.
func bucketKey(r *http.Request) string {
	identity := ctxdata.GetUId(r.Context())
	if identity == "" {
		identity = clientIP(r.RemoteAddr)
	}
	if identity == "" {
		identity = "unknown"
	}
	return r.Method + "|" + r.URL.Path + "|" + identity
}

func clientIP(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err == nil {
		return host
	}
	return remoteAddr
}
