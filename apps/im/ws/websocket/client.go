package websocket

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// ErrClientNotConnected 表示客户端当前没有可用连接且受重连间隔限制未拨号。
var ErrClientNotConnected = errors.New("websocket client connection is not established")

// 默认超时：一个卡死的 TCP 连接绝不能让调用方（消费推送协程）无限阻塞。
const (
	defaultClientWriteTimeout   = 10 * time.Second
	defaultClientDialTimeout    = 10 * time.Second
	defaultClientRedialInterval = time.Second
	defaultClientPingInterval   = 30 * time.Second
)

type Client interface {
	Close() error
	Send(v any) error
	Read(v any) error
}

type client struct {
	*websocket.Conn
	host string
	opt  dailOption
	mu   sync.Mutex

	// lastDialFailNs 限制重连频率：拨号失败后的间隔内不再发起拨号，
	// 避免网关不可达/令牌失效时每次 Send 都立刻重拨形成风暴。
	lastDialFailNs atomic.Int64

	// stop 关闭 keepalive ping 协程；stopOnce 保证 Close 可被重复调用。
	stop     chan struct{}
	stopOnce sync.Once
}

func NewClient(host string, opts ...DailOptions) (*client, error) {
	opt := newDailOptions(opts...)
	c := &client{
		Conn: nil,
		host: host,
		opt:  opt,
		stop: make(chan struct{}),
	}
	conn, err := c.dail()
	if err != nil {
		return nil, err
	}
	c.Conn = conn
	c.startKeepalive()
	return c, nil
}

func MustNewClient(host string, opts ...DailOptions) *client {
	c, err := NewClient(host, opts...)
	if err != nil {
		panic(err)
	}
	return c
}

func (c *client) dail() (*websocket.Conn, error) {
	u := url.URL{Scheme: "ws", Host: c.host, Path: c.opt.pattern}
	dialer := &websocket.Dialer{
		HandshakeTimeout: c.opt.dialTimeout,
	}
	// headerFunc（如有）在每次拨号时求值，用于重新读取可能已续期的令牌
	header := c.opt.header
	if c.opt.headerFunc != nil {
		header = c.opt.headerFunc()
	}
	if header == nil {
		header = http.Header{}
	}
	conn, _, err := dialer.Dial(u.String(), header)
	return conn, err
}

// allowRedial 报告距上次拨号失败是否已超过重连间隔。
func (c *client) allowRedial() bool {
	last := c.lastDialFailNs.Load()
	if last == 0 {
		return true
	}
	return time.Since(time.Unix(0, last)) >= c.opt.redialInterval
}

func (c *client) writeWithDeadline(data []byte) error {
	if c.opt.writeTimeout > 0 {
		_ = c.Conn.SetWriteDeadline(time.Now().Add(c.opt.writeTimeout))
		defer c.Conn.SetWriteDeadline(time.Time{})
	}
	return c.Conn.WriteMessage(websocket.TextMessage, data)
}

// Send writes v, redialing at most once when the connection is broken.
// Writes carry a deadline, so a wedged peer cannot block the caller forever.
func (c *client) Send(v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	writeErr := ErrClientNotConnected
	if c.Conn != nil {
		writeErr = c.writeWithDeadline(data)
		if writeErr == nil {
			return nil
		}
		_ = c.Conn.Close()
		c.Conn = nil
	}
	if !c.allowRedial() {
		return writeErr
	}
	conn, dialErr := c.dail()
	if dialErr != nil {
		c.lastDialFailNs.Store(time.Now().UnixNano())
		return dialErr
	}
	c.lastDialFailNs.Store(0)
	c.Conn = conn
	return c.writeWithDeadline(data)
}

// startKeepalive 周期发送 ping 控制帧。半开连接在下一次业务写入前就会被
// 写超时暴露（而不是静默等到对端读超时），同时保持 NAT 映射不过期。
// WriteControl 可与其他写方法并发调用，不与 Send 的写路径竞争。
func (c *client) startKeepalive() {
	if c.opt.pingInterval <= 0 {
		return
	}
	go func() {
		ticker := time.NewTicker(c.opt.pingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-c.stop:
				return
			case <-ticker.C:
				c.mu.Lock()
				conn := c.Conn
				c.mu.Unlock()
				if conn == nil {
					continue
				}
				// 失败无需处理：连接已坏时下一次 Send 会走重拨路径
				_ = conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(c.opt.writeTimeout))
			}
		}
	}()
}

func (c *client) Read(v any) error {
	c.mu.Lock()
	conn := c.Conn
	c.mu.Unlock()
	if conn == nil {
		return websocket.ErrCloseSent
	}
	_, data, err := conn.ReadMessage()
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

func (c *client) Close() error {
	c.stopOnce.Do(func() { close(c.stop) })
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.Conn != nil {
		return c.Conn.Close()
	}
	return nil
}
