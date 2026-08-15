/**
 * @author: dn-jinmin/dn-jinmin
 * @doc:
 */

package constants

const (
	REDIS_SYSTEM_ROOT_TOKEN = "system:root:token"
	REDIS_ONLINE_USER       = "online:user"
	// REDIS_ONLINE_USER_TTL_SECONDS is refreshed on WS activity and is
	// slightly larger than the maximum WS idle period.
	REDIS_ONLINE_USER_TTL_SECONDS = 15 * 60
)
