/**
 * @author: dn-jinmin/dn-jinmin
 * @doc:
 */

package websocket

import (
	"net/http"
	"time"
)

type DailOptions func(option *dailOption)

type dailOption struct {
	pattern        string
	header         http.Header
	headerFunc     func() http.Header
	writeTimeout   time.Duration
	dialTimeout    time.Duration
	redialInterval time.Duration
	pingInterval   time.Duration
}

func newDailOptions(opts ...DailOptions) dailOption {
	o := dailOption{
		pattern:        "/ws",
		header:         nil,
		writeTimeout:   defaultClientWriteTimeout,
		dialTimeout:    defaultClientDialTimeout,
		redialInterval: defaultClientRedialInterval,
		pingInterval:   defaultClientPingInterval,
	}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}
func WithClientPatten(pattern string) DailOptions {
	return func(opt *dailOption) {
		opt.pattern = pattern
	}
}
func WithClientHeader(header http.Header) DailOptions {
	return func(opt *dailOption) {
		opt.header = header
	}
}

// WithClientHeaderFunc 在每次拨号时动态求值请求头。
// 典型用途：系统客户端在重连时重新从 Redis 读取可能已续期的令牌，
// 避免沿用启动时读取的旧令牌导致认证永远失败。
func WithClientHeaderFunc(f func() http.Header) DailOptions {
	return func(opt *dailOption) {
		opt.headerFunc = f
	}
}

// WithClientTimeouts 设置每帧写超时与拨号（握手）超时。
func WithClientTimeouts(write, dial time.Duration) DailOptions {
	return func(opt *dailOption) {
		if write > 0 {
			opt.writeTimeout = write
		}
		if dial > 0 {
			opt.dialTimeout = dial
		}
	}
}

// WithClientRedialInterval 设置两次拨号尝试之间的最小间隔。
func WithClientRedialInterval(interval time.Duration) DailOptions {
	return func(opt *dailOption) {
		if interval > 0 {
			opt.redialInterval = interval
		}
	}
}

// WithClientPingInterval 设置 keepalive ping 的发送间隔，传 0 关闭。
// ping 让半开连接在下一次写入前就被发现，同时保持 NAT 映射不失效。
func WithClientPingInterval(interval time.Duration) DailOptions {
	return func(opt *dailOption) {
		opt.pingInterval = interval
	}
}
