// Package interceptor 提供拦截器共享的分布式请求协调能力。
package interceptor

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/zeromicro/go-zero/core/stores/redis"
)

const idempotencyKeyPrefix = "ccg-chat:idempotency:"

const (
	acquireScript = `
local state = redis.call('HGET', KEYS[1], 'state')
if not state then
    redis.call('HSET', KEYS[1],
        'state', 'processing',
        'request_hash', ARGV[1],
        'owner_token', ARGV[2])
    redis.call('EXPIRE', KEYS[1], ARGV[3])
    return {'acquired'}
end

local request_hash = redis.call('HGET', KEYS[1], 'request_hash')
if request_hash ~= ARGV[1] then
    return {'conflict'}
end

if state == 'completed' then
    return {'completed', redis.call('HGET', KEYS[1], 'payload') or ''}
end

if state == 'processing' then
    return {'processing'}
end

return {'invalid'}
`
	completeScript = `
if redis.call('HGET', KEYS[1], 'state') ~= 'processing' then
    return 0
end
if redis.call('HGET', KEYS[1], 'request_hash') ~= ARGV[1] then
    return 0
end
if redis.call('HGET', KEYS[1], 'owner_token') ~= ARGV[2] then
    return 0
end

redis.call('HSET', KEYS[1], 'state', 'completed', 'payload', ARGV[3])
redis.call('HDEL', KEYS[1], 'owner_token')
redis.call('EXPIRE', KEYS[1], ARGV[4])
return 1
`
	abortScript = `
if redis.call('HGET', KEYS[1], 'state') ~= 'processing' then
    return 0
end
if redis.call('HGET', KEYS[1], 'owner_token') ~= ARGV[1] then
    return 0
end

return redis.call('DEL', KEYS[1])
`
)

var (
	// ErrOwnershipLost 表示幂等租约已过期或已不再属于当前请求。
	ErrOwnershipLost = errors.New("idempotency ownership lost")
	// ErrInvalidStoreResult 表示 Redis Lua 脚本返回了无法识别的数据。
	ErrInvalidStoreResult = errors.New("invalid idempotency store result")
)

// IdempotencyState 描述请求在共享幂等状态机中的状态。
type IdempotencyState uint8

const (
	// IdempotencyStateUnknown 是未初始化或无法识别的状态。
	IdempotencyStateUnknown IdempotencyState = iota
	// IdempotencyStateAcquired 表示当前请求获得执行权。
	IdempotencyStateAcquired
	// IdempotencyStateProcessing 表示相同请求正在其他执行者中运行。
	IdempotencyStateProcessing
	// IdempotencyStateCompleted 表示相同请求已经完成，可以重放 Payload。
	IdempotencyStateCompleted
	// IdempotencyStateConflict 表示同一幂等键被用于不同请求内容。
	IdempotencyStateConflict
)

// AcquireResult 是 IdempotencyStore.Acquire 返回的状态和可重放数据。
type AcquireResult struct {
	State   IdempotencyState
	Payload []byte
}

// IdempotencyStore 定义分布式幂等中间件需要的原子状态转换。
// Complete 和 Abort 必须校验 ownerToken，避免旧请求删除或覆盖新执行者的状态。
type IdempotencyStore interface {
	Acquire(ctx context.Context, key, requestHash, ownerToken string) (AcquireResult, error)
	Complete(ctx context.Context, key, requestHash, ownerToken string, payload []byte) error
	Abort(ctx context.Context, key, ownerToken string) error
}

type redisScriptExecutor interface {
	EvalCtx(ctx context.Context, script string, keys []string, args ...any) (any, error)
}

// RedisIdempotencyStore 使用 Redis Hash 和 Lua 脚本实现跨进程的幂等状态机。
// processing 使用较短租约避免进程崩溃后永久占位，completed 使用独立 TTL 保存可重放结果。
type RedisIdempotencyStore struct {
	redis         redisScriptExecutor
	leaseSeconds  int
	resultSeconds int
}

// NewRedisIdempotencyStore 创建 Redis 幂等状态存储。
// leaseTTL 和 resultTTL 必须为正数，并会向上取整为 Redis 支持的整秒 TTL。
func NewRedisIdempotencyStore(
	rds *redis.Redis,
	leaseTTL time.Duration,
	resultTTL time.Duration,
) (*RedisIdempotencyStore, error) {
	if rds == nil {
		return nil, errors.New("idempotency redis is nil")
	}

	leaseSeconds, err := durationSeconds(leaseTTL)
	if err != nil {
		return nil, fmt.Errorf("invalid idempotency lease ttl: %w", err)
	}
	resultSeconds, err := durationSeconds(resultTTL)
	if err != nil {
		return nil, fmt.Errorf("invalid idempotency result ttl: %w", err)
	}

	return &RedisIdempotencyStore{
		redis:         rds,
		leaseSeconds:  leaseSeconds,
		resultSeconds: resultSeconds,
	}, nil
}

// NewOwnerToken 生成用于标识单次执行权所有者的密码学随机令牌。
func NewOwnerToken() (string, error) {
	var token [32]byte
	if _, err := rand.Read(token[:]); err != nil {
		return "", fmt.Errorf("generate idempotency owner token: %w", err)
	}
	return hex.EncodeToString(token[:]), nil
}

// Acquire 原子创建 processing 状态，或读取已有请求的状态。
func (s *RedisIdempotencyStore) Acquire(
	ctx context.Context,
	key string,
	requestHash string,
	ownerToken string,
) (AcquireResult, error) {
	value, err := s.redis.EvalCtx(
		ctx,
		acquireScript,
		[]string{s.redisKey(key)},
		requestHash,
		ownerToken,
		s.leaseSeconds,
	)
	if err != nil {
		return AcquireResult{}, fmt.Errorf("acquire idempotency key: %w", err)
	}

	values, err := scriptStrings(value)
	if err != nil || len(values) == 0 {
		return AcquireResult{}, fmt.Errorf("decode acquire result: %w", ErrInvalidStoreResult)
	}

	switch values[0] {
	case "acquired":
		return AcquireResult{State: IdempotencyStateAcquired}, nil
	case "processing":
		return AcquireResult{State: IdempotencyStateProcessing}, nil
	case "conflict":
		return AcquireResult{State: IdempotencyStateConflict}, nil
	case "completed":
		if len(values) != 2 {
			return AcquireResult{}, fmt.Errorf("decode completed result: %w", ErrInvalidStoreResult)
		}
		return AcquireResult{
			State:   IdempotencyStateCompleted,
			Payload: []byte(values[1]),
		}, nil
	default:
		return AcquireResult{}, fmt.Errorf("unknown acquire state %q: %w", values[0], ErrInvalidStoreResult)
	}
}

// Complete 仅在 ownerToken 仍持有执行权时保存响应并切换到 completed 状态。
func (s *RedisIdempotencyStore) Complete(
	ctx context.Context,
	key string,
	requestHash string,
	ownerToken string,
	payload []byte,
) error {
	value, err := s.redis.EvalCtx(
		ctx,
		completeScript,
		[]string{s.redisKey(key)},
		requestHash,
		ownerToken,
		payload,
		s.resultSeconds,
	)
	if err != nil {
		return fmt.Errorf("complete idempotency key: %w", err)
	}
	if !scriptSucceeded(value) {
		return ErrOwnershipLost
	}
	return nil
}

// Abort 仅删除 ownerToken 当前持有的 processing 状态，使失败请求可以安全重试。
func (s *RedisIdempotencyStore) Abort(ctx context.Context, key, ownerToken string) error {
	value, err := s.redis.EvalCtx(
		ctx,
		abortScript,
		[]string{s.redisKey(key)},
		ownerToken,
	)
	if err != nil {
		return fmt.Errorf("abort idempotency key: %w", err)
	}
	if !scriptSucceeded(value) {
		return ErrOwnershipLost
	}
	return nil
}

func (s *RedisIdempotencyStore) redisKey(key string) string {
	return idempotencyKeyPrefix + key
}

func durationSeconds(duration time.Duration) (int, error) {
	if duration <= 0 {
		return 0, errors.New("ttl must be positive")
	}
	seconds := math.Ceil(duration.Seconds())
	if seconds > float64(math.MaxInt) {
		return 0, errors.New("ttl is too large")
	}
	return int(seconds), nil
}

func scriptStrings(value any) ([]string, error) {
	values, ok := value.([]any)
	if !ok {
		return nil, ErrInvalidStoreResult
	}

	result := make([]string, 0, len(values))
	for _, item := range values {
		switch typed := item.(type) {
		case string:
			result = append(result, typed)
		case []byte:
			result = append(result, string(typed))
		default:
			return nil, ErrInvalidStoreResult
		}
	}
	return result, nil
}

func scriptSucceeded(value any) bool {
	switch typed := value.(type) {
	case int64:
		return typed == 1
	case uint64:
		return typed == 1
	case string:
		return typed == "1"
	default:
		return false
	}
}
