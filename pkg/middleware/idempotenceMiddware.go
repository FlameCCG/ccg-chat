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
		r = r.WithContext(interceptor.ContextWithVal(r.Context()))
		next(w, r)
	}
}
