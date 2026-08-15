package websocket

import (
	"fmt"
	"github.com/gorilla/websocket" // WebSocket 库
	"net/http"
	"sync"
	"time"
)

// Conn 封装了 WebSocket 连接，增加了“空闲检测”和“关闭信号”等功能
type Conn struct {
	idleMu            sync.Mutex    // 用于保护 idle 字段的互斥锁
	*websocket.Conn                 // gorilla/websocket 提供的底层连接对象
	Uid               string        // 用户 ID
	s                 *Server       // 指向所在的 Server 对象（管理所有连接）
	idle              time.Time     // 记录上次写消息的时间点，用来判断是否空闲
	maxConnectionIdle time.Duration // 允许的最大空闲时长
	done              chan struct{} // 关闭信号，用来通知 goroutine 停止
	messageMu         sync.Mutex
	readMessage       []*Message          // 缓存读取的消息队列
	readMessageSeq    map[string]*Message // key为消息的id
	messageChan       chan *Message
}

// NewConn 创建一个新的 WebSocket 连接并包装成 Conn
func NewConn(s *Server, w http.ResponseWriter, r *http.Request) *Conn {
	// 使用 gorilla/websocket 提供的升级器，把 HTTP 连接升级为 WebSocket
	c, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		s.Errorf("upgrade err: %v", err)
		return nil
	}
	// 初始化 Conn
	conn := &Conn{
		Conn:              c,
		s:                 s,
		idle:              time.Now(), // 刚建立时，认为刚“活跃”过
		maxConnectionIdle: s.opt.maxConnectionIdle,
		done:              make(chan struct{}), // 用于关闭信号
		readMessage:       make([]*Message, 0, 2),
		readMessageSeq:    make(map[string]*Message, 2),
		messageChan:       make(chan *Message, 1),
		messageMu:         sync.Mutex{},
	}
	go conn.keepAlive() // 启动空闲监控 goroutine
	return conn
}

func (c *Conn) appendMsgMq(msg *Message) {
	c.messageMu.Lock()
	defer c.messageMu.Unlock()

	// 看是否已经存在
	if m, ok := c.readMessageSeq[msg.Id]; ok {
		// 已经存在，该消息已经有ack的确认
		if len(c.readMessage) == 0 {
			// 读队列为空
			return
		}
		//  m.AckSeq >= msg.AckSeq
		if m.AckSeq >= msg.AckSeq {
			// 没有进行ack的确认,也有可能是重复的ack消息
			return
		}
		// 更新队列
		c.readMessageSeq[msg.Id] = msg
		fmt.Println("readMessageSeq123123123213", c.readMessageSeq)
		return
	}
	// 还没有ack的确认，避免客户端重复发送多余的ack消息，第一次不带FrameAck第二次发带FrameAck
	if msg.FrameType == FrameAck {
		return
	}
	c.readMessage = append(c.readMessage, msg)
	fmt.Println("readMessage", c.readMessage)
	c.readMessageSeq[msg.Id] = msg
}

// ReadMessage 从客户端读取一条消息
func (c *Conn) ReadMessage() (msgType int, p []byte, err error) {
	defer c.idleMu.Unlock()
	// 直接调用底层 websocket 的读取方法
	msgType, p, err = c.Conn.ReadMessage()
	c.idleMu.Lock()
	fmt.Println("ReadMessage", msgType, string(p), err)
	// 这里把 idle 设置为零值，表示“正在读取，不更新空闲时间”
	// idle 只在写入时更新（见 WriteMessage）
	c.idle = time.Time{}
	return
}

// Close 关闭连接，并发出 done 信号
func (c *Conn) Close() error {
	select {
	case <-c.done:
		// 如果 done 已经关闭，不重复关闭
	default:
		close(c.done) // 通知相关 goroutine 退出
	}
	fmt.Println("Close")
	return c.Conn.Close() // 关闭底层连接
}

// WriteMessage 向客户端写入一条消息
func (c *Conn) WriteMessage(msgType int, data []byte) error {
	c.idleMu.Lock()
	defer c.idleMu.Unlock()
	// 发送消息
	err := c.Conn.WriteMessage(msgType, data)
	// 更新“最后活跃时间”为当前时间
	c.idle = time.Now()
	return err
}

// keepAlive 负责监控连接是否超时空闲
// 如果超过 maxConnectionIdle 没有活动，就关闭连接
func (c *Conn) keepAlive() {
	// 启动一个定时器，初始间隔为最大空闲时间
	fmt.Println("keepAlive", c.maxConnectionIdle)
	idleTimer := time.NewTimer(c.maxConnectionIdle)
	defer idleTimer.Stop()
	for {
		select {
		case <-idleTimer.C:
			fmt.Println("idleTimer进入")
			// 定时器触发，检查是否空闲太久
			c.idleMu.Lock()
			idle := c.idle
			fmt.Println("idle", idle)
			// 如果 idle 是零值，说明正在读取消息，不算空闲
			fmt.Println("idle.IsZero()", idle.IsZero())
			if idle.IsZero() {
				c.idleMu.Unlock()
				// 重新设定定时器，继续等待
				idleTimer.Reset(c.maxConnectionIdle)
				continue
			}
			// 计算剩余的可用时间
			val := c.maxConnectionIdle - time.Since(idle)
			fmt.Println("val", val)
			if val <= 0 {
				// 说明空闲超时，关闭连接
				c.s.Close(c)
				c.idleMu.Unlock()
				return
			}
			// 重新设定定时器，等待剩余时间
			idleTimer.Reset(val)
			c.idleMu.Unlock()
		case <-c.done:
			return
		}
	}
}

// 最开始的时候idle = 0 就是当前时间，然后第一次定时在10s中触发，然后客户端在第8秒的时候执行了
// 写入操作idle = 8 ,然后定时器到了，计算剩余时间为2s,等待2s后也就是12s的时候，再次触发，然后
// 如果客户端在这2s内没有发送消息，那么就是10 - (12 - 8) = 6 , 然后就是18s的时候，再次触发，
// 然后计算10 - (18 - 8) = 0s, 就是超时了，关闭连接。
