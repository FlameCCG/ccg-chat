package websocket

import (
	"encoding/json"
	"net/url"
	"sync"

	"github.com/gorilla/websocket"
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
}

func NewClient(host string, opts ...DailOptions) (*client, error) {
	opt := newDailOptions(opts...)
	c := &client{
		Conn: nil,
		host: host,
		opt:  opt,
	}
	conn, err := c.dail()
	if err != nil {
		return nil, err
	}
	c.Conn = conn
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
	conn, _, err := websocket.DefaultDialer.Dial(u.String(), c.opt.header)
	return conn, err
}

func (c *client) Send(v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.Conn != nil {
		err = c.WriteMessage(websocket.TextMessage, data)
		if err == nil {
			return nil
		}
		_ = c.Conn.Close()
	}
	conn, err := c.dail()
	if err != nil {
		return err
	}
	c.Conn = conn
	return c.WriteMessage(websocket.TextMessage, data)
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
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.Conn != nil {
		return c.Conn.Close()
	}
	return nil
}
