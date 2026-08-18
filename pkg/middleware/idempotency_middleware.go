package middleware

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"easy-chat/ccg-chat/pkg/ctxdata"
	"easy-chat/ccg-chat/pkg/interceptor"
	"easy-chat/ccg-chat/pkg/resultx"
	"easy-chat/ccg-chat/pkg/xerr"
	"github.com/zeromicro/go-zero/core/logx"
)

const (
	idempotencyHeader       = "Idempotency-Key"
	legacyIdempotencyHeader = "X-Idempotency-Key"
	replayedHeader          = "Idempotency-Replayed"
	cleanupTimeout          = 2 * time.Second
)

// IdempotencyConfig 控制 HTTP 幂等键和可缓存请求、响应的大小上限。
type IdempotencyConfig struct {
	MaxKeyBytes  int
	MaxBodyBytes int64
}

// IdempotencyMiddleware 对携带 Idempotency-Key 的非安全 HTTP 请求执行分布式幂等保护。
// 中间件应注册在 JWT 鉴权之后，使键空间能够按认证用户隔离。
type IdempotencyMiddleware struct {
	store        interceptor.IdempotencyStore
	maxKeyBytes  int
	maxBodyBytes int64
}

type cachedHTTPResponse struct {
	Status      int    `json:"status"`
	ContentType string `json:"content_type,omitempty"`
	Body        []byte `json:"body"`
}

// NewIdempotencyMiddleware 创建覆盖完整 HTTP handler 调用链的幂等中间件。
func NewIdempotencyMiddleware(
	store interceptor.IdempotencyStore,
	config IdempotencyConfig,
) (*IdempotencyMiddleware, error) {
	if store == nil {
		return nil, errors.New("idempotency store is nil")
	}
	if config.MaxKeyBytes <= 0 {
		return nil, errors.New("idempotency max key bytes must be positive")
	}
	if config.MaxBodyBytes <= 0 {
		return nil, errors.New("idempotency max body bytes must be positive")
	}

	return &IdempotencyMiddleware{
		store:        store,
		maxKeyBytes:  config.MaxKeyBytes,
		maxBodyBytes: config.MaxBodyBytes,
	}, nil
}

// Handler 返回 go-zero REST Middleware。没有提供幂等键或使用安全 HTTP 方法时直接透传。
func (m *IdempotencyMiddleware) Handler(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if isSafeMethod(r.Method) {
			next(w, r)
			return
		}

		key, err := requestIdempotencyKey(r.Header)
		if err != nil {
			writeMiddlewareError(w, http.StatusBadRequest, xerr.RequestParamError, err.Error())
			return
		}
		if key == "" {
			next(w, r)
			return
		}
		if !validIdempotencyKey(key, m.maxKeyBytes) {
			writeMiddlewareError(w, http.StatusBadRequest, xerr.RequestParamError, "幂等键格式无效")
			return
		}

		userID := ctxdata.GetUId(r.Context())
		if userID == "" {
			writeMiddlewareError(w, http.StatusUnauthorized, xerr.UnauthorizedError, xerr.ErrMsg(xerr.UnauthorizedError))
			return
		}

		body, err := readRequestBody(r, m.maxBodyBytes)
		if err != nil {
			writeMiddlewareError(w, http.StatusRequestEntityTooLarge, xerr.RequestParamError, "请求体过大")
			return
		}

		operationKey := hashFields([]byte(userID), []byte(r.Method), []byte(r.URL.Path), []byte(key))
		requestHash := hashFields([]byte(r.Header.Get("Content-Type")), []byte(r.URL.RawQuery), body)
		ownerToken, err := interceptor.NewOwnerToken()
		if err != nil {
			logx.WithContext(r.Context()).Errorf("generate idempotency owner token: %v", err)
			writeStoreUnavailable(w)
			return
		}

		acquired, err := m.store.Acquire(r.Context(), operationKey, requestHash, ownerToken)
		if err != nil {
			logx.WithContext(r.Context()).Errorf("acquire idempotency state: %v", err)
			writeStoreUnavailable(w)
			return
		}

		switch acquired.State {
		case interceptor.IdempotencyStateCompleted:
			if err := replayResponse(w, acquired.Payload); err != nil {
				logx.WithContext(r.Context()).Errorf("decode idempotency response: %v", err)
				writeStoreUnavailable(w)
			}
			return
		case interceptor.IdempotencyStateProcessing:
			w.Header().Set("Retry-After", "1")
			writeMiddlewareError(w, http.StatusConflict, xerr.ConflictError, "相同请求正在处理中，请稍后重试")
			return
		case interceptor.IdempotencyStateConflict:
			writeMiddlewareError(w, http.StatusConflict, xerr.ConflictError, "幂等键已用于其他请求")
			return
		case interceptor.IdempotencyStateAcquired:
			m.execute(w, r, next, operationKey, requestHash, ownerToken)
			return
		default:
			logx.WithContext(r.Context()).Errorf("unexpected idempotency state: %d", acquired.State)
			writeStoreUnavailable(w)
		}
	}
}

func (m *IdempotencyMiddleware) execute(
	w http.ResponseWriter,
	r *http.Request,
	next http.HandlerFunc,
	operationKey string,
	requestHash string,
	ownerToken string,
) {
	completed := false
	defer func() {
		if completed {
			return
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), cleanupTimeout)
		defer cancel()
		if err := m.store.Abort(ctx, operationKey, ownerToken); err != nil && !errors.Is(err, interceptor.ErrOwnershipLost) {
			logx.WithContext(r.Context()).Errorf("abort idempotency state: %v", err)
		}
	}()

	buffer := newBufferedResponseWriter()
	next(buffer, r)

	statusCode := buffer.statusCode()
	if statusCode >= http.StatusOK && statusCode < http.StatusMultipleChoices && int64(buffer.body.Len()) <= m.maxBodyBytes {
		payload, err := json.Marshal(cachedHTTPResponse{
			Status:      statusCode,
			ContentType: buffer.Header().Get("Content-Type"),
			Body:        buffer.body.Bytes(),
		})
		if err == nil {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), cleanupTimeout)
			err = m.store.Complete(ctx, operationKey, requestHash, ownerToken, payload)
			cancel()
		}
		if err != nil {
			logx.WithContext(r.Context()).Errorf("complete idempotency state: %v", err)
		} else {
			completed = true
		}
	}

	buffer.Header().Set(replayedHeader, "false")
	buffer.flushTo(w)
}

func requestIdempotencyKey(header http.Header) (string, error) {
	key := header.Get(idempotencyHeader)
	legacyKey := header.Get(legacyIdempotencyHeader)
	if key != "" && legacyKey != "" && key != legacyKey {
		return "", errors.New("幂等键请求头不一致")
	}
	if key != "" {
		return key, nil
	}
	return legacyKey, nil
}

func validIdempotencyKey(key string, maxBytes int) bool {
	if len(key) == 0 || len(key) > maxBytes {
		return false
	}
	for index := range len(key) {
		if key[index] < '!' || key[index] > '~' {
			return false
		}
	}
	return true
}

func isSafeMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	default:
		return false
	}
}

func readRequestBody(r *http.Request, maxBytes int64) ([]byte, error) {
	if r.Body == nil {
		return []byte{}, nil
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > maxBytes {
		return nil, errors.New("request body exceeds idempotency limit")
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	return body, nil
}

func hashFields(fields ...[]byte) string {
	hash := sha256.New()
	var length [8]byte
	for _, field := range fields {
		binary.BigEndian.PutUint64(length[:], uint64(len(field)))
		_, _ = hash.Write(length[:])
		_, _ = hash.Write(field)
	}
	return hex.EncodeToString(hash.Sum(nil))
}

func replayResponse(w http.ResponseWriter, payload []byte) error {
	var cached cachedHTTPResponse
	if err := json.Unmarshal(payload, &cached); err != nil {
		return err
	}
	if cached.Status < 100 || cached.Status > 999 {
		return errors.New("invalid cached http status")
	}
	if cached.ContentType != "" {
		w.Header().Set("Content-Type", cached.ContentType)
	}
	w.Header().Set(replayedHeader, "true")
	w.WriteHeader(cached.Status)
	_, err := w.Write(cached.Body)
	return err
}

func writeStoreUnavailable(w http.ResponseWriter) {
	writeMiddlewareError(w, http.StatusServiceUnavailable, xerr.ServerCommonError, "幂等服务暂不可用，请稍后重试")
}

func writeMiddlewareError(w http.ResponseWriter, statusCode, businessCode int, message string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(resultx.Fail(businessCode, message))
}

type bufferedResponseWriter struct {
	header      http.Header
	body        bytes.Buffer
	status      int
	wroteHeader bool
}

func newBufferedResponseWriter() *bufferedResponseWriter {
	return &bufferedResponseWriter{
		header: make(http.Header),
	}
}

func (w *bufferedResponseWriter) Header() http.Header {
	return w.header
}

func (w *bufferedResponseWriter) WriteHeader(statusCode int) {
	if w.wroteHeader {
		return
	}
	w.status = statusCode
	w.wroteHeader = true
}

func (w *bufferedResponseWriter) Write(data []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.body.Write(data)
}

func (w *bufferedResponseWriter) statusCode() int {
	if !w.wroteHeader {
		return http.StatusOK
	}
	return w.status
}

func (w *bufferedResponseWriter) flushTo(destination http.ResponseWriter) {
	for key, values := range w.header {
		for _, value := range values {
			destination.Header().Add(key, value)
		}
	}
	destination.WriteHeader(w.statusCode())
	_, _ = destination.Write(w.body.Bytes())
}
