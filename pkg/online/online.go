// Package online 管理基于 Redis 的用户在线状态。
//
// 每个用户独占一个键 online:user:{uid}，值为该用户最近活跃的 Unix 秒
// 时间戳，键 TTL 为在线窗口。相比旧的单 Hash 结构（字段无法独立过期，
// 崩溃残留的字段要靠读方结合时间戳兜底判定），每个键的 TTL 就是该用户的
// 在线窗口，进程崩溃残留的键会自然过期。值内时间戳作为第二道防线保留：
// 键被误写成无 TTL 时，读方仍能按时间戳逻辑过期。
package online

import (
	"context"
	"strconv"
	"strings"
	"time"

	"ccg-chat/pkg/constants"
	"github.com/zeromicro/go-zero/core/stores/redis"
)

const (
	sessionSeparator     = "|"
	refreshSessionScript = `
local current = redis.call('GET', KEYS[1])
if not current then return 0 end
local separator = string.find(current, '|', 1, true)
if not separator then return 0 end
if string.sub(current, 1, separator - 1) ~= ARGV[1] then return 0 end
redis.call('SETEX', KEYS[1], ARGV[3], ARGV[2])
return 1`
	removeSessionScript = `
local current = redis.call('GET', KEYS[1])
if not current then return 0 end
local separator = string.find(current, '|', 1, true)
if not separator then return 0 end
if string.sub(current, 1, separator - 1) ~= ARGV[1] then return 0 end
return redis.call('DEL', KEYS[1])`
)

// Key 返回 uid 的在线状态键。
func Key(uid string) string {
	return constants.REDIS_ONLINE_USER_KEY_PREFIX + uid
}

// Mark 将 uid 标记为在线：写入当前时间戳并刷新键 TTL。
// 连接建立与活跃刷新都调用它，因此网络抖动重连后键会被重建，
// 不会出现"重连即永久离线"。
func Mark(ctx context.Context, r *redis.Redis, uid string, at time.Time) error {
	return MarkSession(ctx, r, uid, "legacy", at)
}

func MarkSession(ctx context.Context, r *redis.Redis, uid, sessionID string, at time.Time) error {
	if uid == "" || sessionID == "" {
		return nil
	}
	return r.SetexCtx(ctx, Key(uid), sessionValue(sessionID, at), int(constants.REDIS_ONLINE_USER_TTL_SECONDS))
}

func RefreshSession(ctx context.Context, r *redis.Redis, uid, sessionID string, at time.Time) error {
	if uid == "" || sessionID == "" {
		return nil
	}
	_, err := r.EvalCtx(ctx, refreshSessionScript, []string{Key(uid)}, sessionID,
		sessionValue(sessionID, at), int(constants.REDIS_ONLINE_USER_TTL_SECONDS))
	return err
}

// Remove 将 uid 标记为离线。
func Remove(ctx context.Context, r *redis.Redis, uid string) error {
	_, err := r.DelCtx(ctx, Key(uid))
	return err
}

func RemoveSession(ctx context.Context, r *redis.Redis, uid, sessionID string) error {
	if uid == "" || sessionID == "" {
		return nil
	}
	_, err := r.EvalCtx(ctx, removeSessionScript, []string{Key(uid)}, sessionID)
	return err
}

// OnlineMap 批量返回 uids 中各用户的在线状态。空 uid 视为离线。
func OnlineMap(ctx context.Context, r *redis.Redis, uids []string) (map[string]bool, error) {
	res := make(map[string]bool, len(uids))
	dedup := make([]string, 0, len(uids))
	for _, uid := range uids {
		if uid == "" {
			continue
		}
		if _, ok := res[uid]; !ok {
			res[uid] = false
			dedup = append(dedup, uid)
		}
	}
	if len(dedup) == 0 {
		return res, nil
	}
	keys := make([]string, len(dedup))
	for i, uid := range dedup {
		keys[i] = Key(uid)
	}
	values, err := r.MgetCtx(ctx, keys...)
	if err != nil {
		return nil, err
	}
	for i, uid := range dedup {
		res[uid] = i < len(values) && IsOnline(values[i])
	}
	return res, nil
}

// IsOnline 判定键值（活跃时间戳）是否仍在有效期内。
// 解析失败（历史版本存的是 token 明文等）一律按离线处理。
func IsOnline(value string) bool {
	if separator := strings.Index(value, sessionSeparator); separator >= 0 {
		value = value[separator+1:]
	}
	ts, err := strconv.ParseInt(value, 10, 64)
	if err != nil || ts <= 0 {
		return false
	}
	return time.Since(time.Unix(ts, 0)) < constants.REDIS_ONLINE_USER_TTL_SECONDS*time.Second
}

func sessionValue(sessionID string, at time.Time) string {
	return sessionID + sessionSeparator + strconv.FormatInt(at.Unix(), 10)
}
