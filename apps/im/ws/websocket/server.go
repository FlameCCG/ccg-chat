package websocket

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/gorilla/websocket"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/threading"
	"net/http"
	"sync"
	"time"
)

type Server struct {
	sync.RWMutex
	authentication Authentication
	opt            *serverOption
	*threading.TaskRunner
	routes     map[string]HandlerFunc
	addr       string
	patten     string
	connToUser map[*Conn]string
	userToConn map[string]*Conn
	upgrader   *websocket.Upgrader
	logx.Logger
}
type AckType int

const (
	NoAck AckType = iota
	OnlyAck
	RigorAck
)

func (t AckType) ToString() string {
	switch t {
	case OnlyAck:
		return "OnlyAck"
	case RigorAck:
		return "RigorAck"
	}
	return "NoAck"
}

func (s *Server) AddRoute(rs []Route) {
	for _, r := range rs {
		s.routes[r.Method] = r.Handler
	}
}

func NewServer(addr string, opts ...ServerOptions) *Server {
	opt := newServerOption(opts...)
	return &Server{
		routes:         make(map[string]HandlerFunc),
		opt:            opt,
		authentication: opt.Authentication,
		connToUser:     make(map[*Conn]string),
		userToConn:     make(map[string]*Conn),
		patten:         opt.patten,
		addr:           addr,
		upgrader:       &websocket.Upgrader{},
		Logger:         logx.WithContext(context.Background()),
		TaskRunner:     threading.NewTaskRunner(opt.concurrency),
	}
}

// 读取消息的ack
func (s *Server) readAck(conn *Conn) {
	fmt.Println(123)
	for {
		select {
		case <-conn.done:
			// 连接关闭
			s.Infof("close read ack uid: %v", conn.Uid)
			return
		default:
		}
		// 从队列中读取新的消息
		conn.messageMu.Lock()
		//fmt.Println("len(conn.readMessage)", len(conn.readMessage))
		if len(conn.readMessage) == 0 {
			conn.messageMu.Unlock()
			time.Sleep(100 * time.Microsecond)
			continue
		}

		// 取出第一个消息
		msg := conn.readMessage[0]
		fmt.Println("s.opt.ack", s.opt.ack)
		// 判断ack的方式
		switch s.opt.ack {
		case OnlyAck: // 只需要一次应答
			// 直接给客户端应答
			s.Send(&Message{
				FrameType: FrameAck,
				Id:        msg.Id,
				AckSeq:    msg.AckSeq + 1,
			}, conn)
			// 进行业务处理
			// 从队列中删除消息
			conn.readMessage = conn.readMessage[1:]
			conn.messageMu.Unlock()
			conn.messageChan <- msg
		case RigorAck: // 相互之间都需要应答
			// 先回
			fmt.Println("msg.AckSeq", msg.AckSeq)
			if msg.AckSeq == 0 {
				// 还未确认，先回应确认
				conn.readMessage[0].AckSeq++
				conn.readMessage[0].ackTime = time.Now() // 服务端发给客户端的ack时间
				s.Send(&Message{
					FrameType: FrameAck,
					Id:        msg.Id,
					AckSeq:    msg.AckSeq,
				}, conn)
				s.Infof("message ack RigorAck mid %v, seq %v,ackTime %v", msg.Id, msg.AckSeq, msg.ackTime)
				conn.messageMu.Unlock()
				continue
			}
			// 已经确认过，第二次确认
			// 1. 客户端返回结果，再一次确认
			// 得到客户端的的序号
			msgReq := conn.readMessageSeq[msg.Id]
			if msgReq.AckSeq > msg.AckSeq {
				// 说明客户端已经确认过，直接处理消息
				conn.readMessage = conn.readMessage[1:]
				conn.messageMu.Unlock()
				conn.messageChan <- msg
				s.Infof("message ack RigorAck success mid: %v", msg.Id)
				continue
			}

			// 2. 客户端没有确认，考虑是否超过了ack的确认时间
			val := s.opt.ackTimeout - time.Since(msg.ackTime)
			if !msg.ackTime.IsZero() && val <= 0 {
				// 2.2 超过结束确认
				delete(conn.readMessageSeq, msg.Id)
				conn.readMessage = conn.readMessage[1:]
				conn.messageMu.Unlock()
				continue
			}
			// 2.1 未超过，重新发送
			s.Send(&Message{
				FrameType: FrameAck,
				Id:        msg.Id,
				AckSeq:    msg.AckSeq,
			}, conn)
			conn.messageMu.Unlock()
			time.Sleep(3 * time.Second)
		}
	}
}

func (s *Server) ServerWs(w http.ResponseWriter, r *http.Request) {
	defer func() {
		if r := recover(); r != nil {
			s.Errorf("server handler ws panic: %v", r)
		}
	}()
	conn := NewConn(s, w, r)
	if conn == nil {
		return
	}
	if !s.authentication.Auth(w, r) {
		s.Send(&Message{FrameType: FrameData, Data: fmt.Sprintf("auth failed")}, conn)
		conn.Close()
		return
	}
	s.addConn(conn, r)
	go s.handlerConn(conn)
}

// 读取之后任务的处理
func (s *Server) handlerWrite(conn *Conn) {
	for {
		select {
		case <-conn.done:
			// 连接关闭
			return
		case message := <-conn.messageChan:
			// 每条消息交给 goroutine 处理，避免阻塞
			go func(msg *Message) {
				switch msg.FrameType {
				case FramePing:
					// ping/pong 一般直接同步写，不必太复杂
					s.Send(Message{FrameType: FramePing}, conn)
				case FrameData:
					fmt.Println("handlerWrite message", msg)
					// 根据 method 找到对应的 handler
					if handler, ok := s.routes[msg.Method]; ok {
						handler(s, conn, msg)
					} else {
						s.Send(&Message{
							FrameType: FrameData,
							Data:      fmt.Sprintf("method %s not found", msg.Method),
						}, conn)
					}
				}

				// ack 的清理逻辑也要保证线程安全
				if s.isAck(msg) {
					conn.messageMu.Lock()
					delete(conn.readMessageSeq, msg.Id)
					conn.messageMu.Unlock()
				}
			}(message)
		}
	}
}

func (s *Server) SendByUserId(msg interface{}, sendIds ...string) error {
	if len(sendIds) == 0 {
		return nil
	}
	return s.Send(msg, s.GetConns(sendIds...)...)
}

func (s *Server) Send(msg interface{}, conns ...*Conn) error {
	if len(conns) == 0 {
		return nil
	}
	data, err := json.Marshal(msg)
	fmt.Println("send message", string(data))
	if err != nil {
		return err
	}
	for _, conn := range conns {
		if err = conn.WriteMessage(websocket.TextMessage, data); err != nil {
			s.Logger.Infof("write message error: %v", err)
			continue
		}
	}
	return nil
}

func (s *Server) addConn(conn *Conn, req *http.Request) {
	uid := s.authentication.UserId(req)
	fmt.Println("add conn", uid)
	s.RWMutex.Lock()
	defer s.RWMutex.Unlock()

	// 如果用户已经存在，则关闭之前的连接
	if c := s.userToConn[uid]; c != nil {
		c.Close()
	}
	s.connToUser[conn] = uid
	s.userToConn[uid] = conn
	for uidd, c := range s.userToConn {
		fmt.Printf("connToUser uid %v, conn %v\n", uidd, c)
	}
}

func (s *Server) GetConn(uid string) *Conn {
	s.RWMutex.RLock()
	defer s.RWMutex.RUnlock()
	return s.userToConn[uid]
}

func (s *Server) GetConns(uids ...string) []*Conn {
	if len(uids) == 0 {
		return nil
	}
	s.RWMutex.RLock()
	defer s.RWMutex.RUnlock()
	res := make([]*Conn, 0, len(uids))
	for _, uid := range uids {
		res = append(res, s.userToConn[uid])
	}
	return res
}

func (s *Server) GetUsers(conns ...*Conn) []string {
	s.RWMutex.RLock()
	defer s.RWMutex.RUnlock()
	var res []string
	if len(conns) == 0 {
		// 获取全部
		res = make([]string, 0, len(s.connToUser))
		for _, uid := range s.connToUser {
			res = append(res, uid)
		}
	} else {
		// 获取部分
		res = make([]string, 0, len(conns))
		for _, conn := range conns {
			res = append(res, s.connToUser[conn])
		}
	}
	return res
}

func (s *Server) Close(conn *Conn) {
	s.RWMutex.Lock()
	defer s.RWMutex.Unlock()
	uid := s.connToUser[conn]
	if uid == "" {
		// 已经被关闭
		return
	}
	delete(s.connToUser, conn)
	delete(s.userToConn, uid)
	conn.Close()
}
func (s *Server) handlerConn(conn *Conn) {
	uids := s.GetUsers(conn)
	conn.Uid = uids[0]

	// 处理消息
	go s.handlerWrite(conn)
	fmt.Println("s.isAck(nil)", s.isAck(nil))
	if s.isAck(nil) {
		go s.readAck(conn)
	}

	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			s.Errorf("websocket read message error: %v", err)
			s.Close(conn)
			return
		}
		var message Message
		if err = json.Unmarshal(msg, &message); err != nil {
			s.Errorf("unmarshal message error: %v", err)
			s.Close(conn)
			return
		}
		// 根据消息的类型进行处理
		if s.isAck(&message) {
			s.Infof("conn message read ack msg: %v", message)
			conn.appendMsgMq(&message)
		} else {
			// 不需要ack，直接处理消息
			conn.messageChan <- &message
		}
	}
}

func (s *Server) isAck(msg *Message) bool {
	if msg == nil {
		return s.opt.ack != NoAck
	}
	return s.opt.ack != NoAck && msg.FrameType != FrameNoAck
}

func (s *Server) Start() {
	http.HandleFunc(s.patten, s.ServerWs)
	s.Info(http.ListenAndServe(s.addr, nil))
}

func (s *Server) Stop() {
	fmt.Println("server stop")
}
