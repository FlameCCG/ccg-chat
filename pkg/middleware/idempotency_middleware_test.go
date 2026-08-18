package middleware

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"easy-chat/ccg-chat/pkg/ctxdata"
	"easy-chat/ccg-chat/pkg/interceptor"
)

type memoryIdempotencyRecord struct {
	requestHash string
	ownerToken  string
	payload     []byte
	completed   bool
}

type memoryIdempotencyStore struct {
	mu      sync.Mutex
	records map[string]memoryIdempotencyRecord
	err     error
}

func newMemoryIdempotencyStore() *memoryIdempotencyStore {
	return &memoryIdempotencyStore{
		records: make(map[string]memoryIdempotencyRecord),
	}
}

func (s *memoryIdempotencyStore) Acquire(
	_ context.Context,
	key string,
	requestHash string,
	ownerToken string,
) (interceptor.AcquireResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return interceptor.AcquireResult{}, s.err
	}
	record, ok := s.records[key]
	if !ok {
		s.records[key] = memoryIdempotencyRecord{
			requestHash: requestHash,
			ownerToken:  ownerToken,
		}
		return interceptor.AcquireResult{State: interceptor.IdempotencyStateAcquired}, nil
	}
	if record.requestHash != requestHash {
		return interceptor.AcquireResult{State: interceptor.IdempotencyStateConflict}, nil
	}
	if record.completed {
		return interceptor.AcquireResult{
			State:   interceptor.IdempotencyStateCompleted,
			Payload: append([]byte(nil), record.payload...),
		}, nil
	}
	return interceptor.AcquireResult{State: interceptor.IdempotencyStateProcessing}, nil
}

func (s *memoryIdempotencyStore) Complete(
	_ context.Context,
	key string,
	requestHash string,
	ownerToken string,
	payload []byte,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.records[key]
	if !ok || record.requestHash != requestHash || record.ownerToken != ownerToken || record.completed {
		return interceptor.ErrOwnershipLost
	}
	record.completed = true
	record.ownerToken = ""
	record.payload = append([]byte(nil), payload...)
	s.records[key] = record
	return nil
}

func (s *memoryIdempotencyStore) Abort(_ context.Context, key, ownerToken string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.records[key]
	if !ok || record.ownerToken != ownerToken || record.completed {
		return interceptor.ErrOwnershipLost
	}
	delete(s.records, key)
	return nil
}

func TestIdempotencyMiddlewareReplaysCompletedResponseAcrossInstances(t *testing.T) {
	store := newMemoryIdempotencyStore()
	firstMiddleware := newTestIdempotencyMiddleware(t, store)
	secondMiddleware := newTestIdempotencyMiddleware(t, store)
	var calls atomic.Int32
	endpoint := func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"code":200,"data":{"id":"group-1"}}`))
	}
	firstHandler := firstMiddleware.Handler(endpoint)
	secondHandler := secondMiddleware.Handler(endpoint)

	first := performIdempotentRequest(t, firstHandler, "user-1", "request-1", `{"name":"group"}`)
	second := performIdempotentRequest(t, secondHandler, "user-1", "request-1", `{"name":"group"}`)

	if calls.Load() != 1 {
		t.Fatalf("handler calls = %d, want 1", calls.Load())
	}
	if first.Code != http.StatusCreated || second.Code != http.StatusCreated {
		t.Fatalf("status codes = %d/%d, want %d", first.Code, second.Code, http.StatusCreated)
	}
	if first.Body.String() != second.Body.String() {
		t.Fatalf("replayed body = %q, want %q", second.Body.String(), first.Body.String())
	}
	if first.Header().Get(replayedHeader) != "false" {
		t.Fatalf("first replay header = %q", first.Header().Get(replayedHeader))
	}
	if second.Header().Get(replayedHeader) != "true" {
		t.Fatalf("second replay header = %q", second.Header().Get(replayedHeader))
	}
}

func TestIdempotencyMiddlewareRejectsKeyReuseWithDifferentRequest(t *testing.T) {
	store := newMemoryIdempotencyStore()
	middleware := newTestIdempotencyMiddleware(t, store)
	var calls atomic.Int32
	handler := middleware.Handler(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	_ = performIdempotentRequest(t, handler, "user-1", "request-1", `{"name":"first"}`)
	conflict := performIdempotentRequest(t, handler, "user-1", "request-1", `{"name":"second"}`)

	if conflict.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d", conflict.Code, http.StatusConflict)
	}
	if calls.Load() != 1 {
		t.Fatalf("handler calls = %d, want 1", calls.Load())
	}
}

func TestIdempotencyMiddlewareScopesKeysByUser(t *testing.T) {
	store := newMemoryIdempotencyStore()
	middleware := newTestIdempotencyMiddleware(t, store)
	var calls atomic.Int32
	handler := middleware.Handler(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	_ = performIdempotentRequest(t, handler, "user-1", "shared-key", `{}`)
	_ = performIdempotentRequest(t, handler, "user-2", "shared-key", `{}`)

	if calls.Load() != 2 {
		t.Fatalf("handler calls = %d, want 2", calls.Load())
	}
}

func TestIdempotencyMiddlewareRejectsConcurrentDuplicate(t *testing.T) {
	store := newMemoryIdempotencyStore()
	middleware := newTestIdempotencyMiddleware(t, store)
	started := make(chan struct{})
	release := make(chan struct{})
	handler := middleware.Handler(func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		<-release
		w.WriteHeader(http.StatusOK)
	})

	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		firstDone <- performIdempotentRequest(t, handler, "user-1", "request-1", `{}`)
	}()
	<-started

	duplicate := performIdempotentRequest(t, handler, "user-1", "request-1", `{}`)
	if duplicate.Code != http.StatusConflict {
		t.Fatalf("duplicate status = %d, want %d", duplicate.Code, http.StatusConflict)
	}
	if duplicate.Header().Get("Retry-After") != "1" {
		t.Fatalf("Retry-After = %q, want 1", duplicate.Header().Get("Retry-After"))
	}

	close(release)
	if first := <-firstDone; first.Code != http.StatusOK {
		t.Fatalf("first status = %d, want %d", first.Code, http.StatusOK)
	}
}

func TestIdempotencyMiddlewareReleasesFailedRequest(t *testing.T) {
	store := newMemoryIdempotencyStore()
	middleware := newTestIdempotencyMiddleware(t, store)
	var calls atomic.Int32
	handler := middleware.Handler(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
	})

	first := performIdempotentRequest(t, handler, "user-1", "request-1", `{}`)
	second := performIdempotentRequest(t, handler, "user-1", "request-1", `{}`)

	if first.Code != http.StatusInternalServerError || second.Code != http.StatusCreated {
		t.Fatalf("status codes = %d/%d, want %d/%d", first.Code, second.Code, http.StatusInternalServerError, http.StatusCreated)
	}
	if calls.Load() != 2 {
		t.Fatalf("handler calls = %d, want 2", calls.Load())
	}
}

func TestIdempotencyMiddlewareFailsClosedWhenStoreUnavailable(t *testing.T) {
	store := newMemoryIdempotencyStore()
	store.err = errors.New("redis unavailable")
	middleware := newTestIdempotencyMiddleware(t, store)
	var called atomic.Bool
	handler := middleware.Handler(func(w http.ResponseWriter, _ *http.Request) {
		called.Store(true)
		w.WriteHeader(http.StatusOK)
	})

	response := performIdempotentRequest(t, handler, "user-1", "request-1", `{}`)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusServiceUnavailable)
	}
	if called.Load() {
		t.Fatal("handler executed while idempotency store was unavailable")
	}
}

func TestIdempotencyMiddlewareBypassesRequestsWithoutKey(t *testing.T) {
	store := newMemoryIdempotencyStore()
	middleware := newTestIdempotencyMiddleware(t, store)
	var calls atomic.Int32
	handler := middleware.Handler(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})

	request := httptest.NewRequest(http.MethodPost, "/v1/social/group", bytes.NewBufferString(`{}`))
	response := httptest.NewRecorder()
	handler(response, request)

	if response.Code != http.StatusNoContent || calls.Load() != 1 {
		t.Fatalf("status/calls = %d/%d, want %d/1", response.Code, calls.Load(), http.StatusNoContent)
	}
}

func newTestIdempotencyMiddleware(t *testing.T, store interceptor.IdempotencyStore) *IdempotencyMiddleware {
	t.Helper()
	middleware, err := NewIdempotencyMiddleware(store, IdempotencyConfig{
		MaxKeyBytes:  128,
		MaxBodyBytes: 1024,
	})
	if err != nil {
		t.Fatalf("NewIdempotencyMiddleware() error = %v", err)
	}
	return middleware
}

func performIdempotentRequest(
	t *testing.T,
	handler http.HandlerFunc,
	userID string,
	key string,
	body string,
) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, "/v1/social/group", bytes.NewBufferString(body))
	request.Header.Set(idempotencyHeader, key)
	request.Header.Set("Content-Type", "application/json")
	request = request.WithContext(context.WithValue(request.Context(), ctxdata.Identify, userID))
	response := httptest.NewRecorder()
	handler(response, request)
	return response
}
