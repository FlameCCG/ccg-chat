/**
 * @author: dn-jinmin/dn-jinmin
 * @doc:
 */

package constants

const (
	REDIS_SYSTEM_ROOT_TOKEN = "system:root:token"
	// REDIS_ONLINE_USER_KEY_PREFIX 在线状态键前缀，每个用户独占一个键
	// online:user:{uid}。键 TTL 即该用户的在线窗口，崩溃残留的键自然过期，
	// 不再依赖读方结合时间戳兜底（时间戳仍作为第二道防线保留在键值中）。
	REDIS_ONLINE_USER_KEY_PREFIX = "online:user:"
	// REDIS_ONLINE_USER_TTL_SECONDS is refreshed on WS activity and is
	// slightly larger than the maximum WS idle period.
	REDIS_ONLINE_USER_TTL_SECONDS = 15 * 60

	// SYSTEM_ROOT_TOKEN_EXPIRE_SECONDS 系统推送令牌（root）的有效期。
	// user rpc 周期性重铸该令牌并写入 Redis（Redis TTL 与之对齐），
	// task 侧每次拨号前重新读取，避免一次性铸造的令牌过期后推送静默失败。
	SYSTEM_ROOT_TOKEN_EXPIRE_SECONDS = 6 * 60 * 60
)
