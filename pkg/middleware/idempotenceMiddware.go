package middleware

import (
	"easy-chat/ccg-chat/pkg/interceptor"
	"net/http"
)

type IdempotentMiddleware struct {
}

func NewIdempotenceMiddleware() *IdempotentMiddleware {
	return &IdempotentMiddleware{}
}
func (m *IdempotentMiddleware) Handler(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-Idempotency-Key")
		if key == "" {
			key = r.Header.Get("Idempotency-Key")
		}
		if key != "" {
			r = r.WithContext(interceptor.ContextWithCustomKey(r.Context(), key))
		} else {
			r = r.WithContext(interceptor.ContextWithVal(r.Context()))
		}
		next(w, r)
	}
}
