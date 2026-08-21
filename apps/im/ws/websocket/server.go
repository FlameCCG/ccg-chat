package websocket

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/zeromicro/go-zero/core/logx"
)

type fanoutTask struct {
	data   []byte
	conns  []*Conn
	sendID string
	done   chan struct{}
}

type Server struct {
	sync.RWMutex
	authentication Authentication
	opt            *serverOption
	routes         map[string]HandlerFunc
	addr           string
	patten         string
	connToUser     map[*Conn]string
	userToConn     map[string]*Conn
	groupToConn    map[string]map[*Conn]struct{}
	connToGroups   map[*Conn]map[string]struct{}
	groupVersions  map[string]int64
	groupSnapshots map[string]*atomic.Pointer[[]*Conn]
	upgrader       *websocket.Upgrader
	logx.Logger

	fanoutWorkers []chan fanoutTask
	fanoutDone    chan struct{}

	httpServer  *http.Server
	mux         *http.ServeMux
	lifecycleMu sync.Mutex
	stopping    bool
	wg          sync.WaitGroup
	stopOnce    sync.Once
	startOnce   sync.Once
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
	s.Lock()
	defer s.Unlock()
	if s.routes == nil {
		s.routes = make(map[string]HandlerFunc)
	}
	for _, r := range rs {
		s.routes[r.Method] = r.Handler
	}
}

func NewServer(addr string, opts ...ServerOptions) *Server {
	opt := newServerOption(opts...)
	s := &Server{
		routes:         make(map[string]HandlerFunc),
		opt:            opt,
		authentication: opt.Authentication,
		connToUser:     make(map[*Conn]string),
		userToConn:     make(map[string]*Conn),
		groupToConn:    make(map[string]map[*Conn]struct{}),
		connToGroups:   make(map[*Conn]map[string]struct{}),
		groupVersions:  make(map[string]int64),
		groupSnapshots: make(map[string]*atomic.Pointer[[]*Conn]),
		patten:         opt.patten,
		addr:           addr,
		upgrader: &websocket.Upgrader{
			HandshakeTimeout: 10 * time.Second,
			ReadBufferSize:   4096,
			WriteBufferSize:  4096,
		},
		Logger: logx.WithContext(context.Background()),
	}
	s.mux = http.NewServeMux()
	s.mux.HandleFunc(s.patten, s.ServerWs)
	s.httpServer = &http.Server{
		Addr:              addr,
		Handler:           s.mux,
		ReadHeaderTimeout: opt.httpReadHeaderTimeout,
		ReadTimeout:       opt.httpReadTimeout,
		WriteTimeout:      opt.httpWriteTimeout,
		IdleTimeout:       opt.httpIdleTimeout,
	}

	numFanoutWorkers := 32
	s.fanoutWorkers = make([]chan fanoutTask, numFanoutWorkers)
	s.fanoutDone = make(chan struct{})
	for i := 0; i < numFanoutWorkers; i++ {
		ch := make(chan fanoutTask, 1024)
		s.fanoutWorkers[i] = ch
		go s.runFanoutWorker(ch, s.fanoutDone)
	}

	return s
}

func (s *Server) runFanoutWorker(tasks <-chan fanoutTask, serverDone <-chan struct{}) {
	for {
		select {
		case <-serverDone:
			return
		case task, ok := <-tasks:
			if !ok {
				return
			}
			for _, conn := range task.conns {
				if conn == nil || conn.Closed() || (task.sendID != "" && conn.Uid == task.sendID) {
					continue
				}
				if err := conn.enqueueOutbound(task.data); err != nil {
					reason := "queue"
					if errors.Is(err, ErrOutboundBytesFull) {
						reason = "bytes"
					}
					wsSlowConnections.Inc(reason)
					go s.Close(conn)
				}
			}
			if task.done != nil {
				task.done <- struct{}{}
			}
		}
	}
}

// readAck drains the ordered ACK queue. It is event-driven: FrameData and
// FrameAck arrivals signal conn.ackNotify, timeouts are handled by one timer
// at a time, and there is no time.After busy-poll loop.
func (s *Server) readAck(conn *Conn) {
	switch s.opt.ack {
	case OnlyAck:
		s.readAckOnly(conn)
	case RigorAck:
		s.readAckRigor(conn)
	}
}

func (s *Server) readAckOnly(conn *Conn) {
	for {
		conn.messageMu.Lock()
		if len(conn.readMessage) == 0 {
			conn.messageMu.Unlock()
			if !conn.waitAckEvent() {
				return
			}
			continue
		}

		msg := conn.readMessage[0]
		conn.readMessage = conn.readMessage[1:]
		delete(conn.readMessageSeq, msg.Id)
		conn.messageMu.Unlock()

		ackSeq := msg.AckSeq + 1
		if err := s.Send(&Message{
			FrameType: FrameAck,
			Id:        msg.Id,
			AckSeq:    ackSeq,
		}, conn); err != nil {
			s.Infof("send ack error uid: %v mid: %v err: %v", conn.Uid, msg.Id, err)
		}
		if !s.dispatchMessage(conn, msg) {
			return
		}
	}
}

func (s *Server) readAckRigor(conn *Conn) {
	for {
		conn.messageMu.Lock()
		if len(conn.readMessage) == 0 {
			conn.messageMu.Unlock()
			if !conn.waitAckEvent() {
				return
			}
			continue
		}

		msg := conn.readMessage[0]
		state := conn.readMessageSeq[msg.Id]
		if state == nil {
			conn.readMessage = conn.readMessage[1:]
			conn.messageMu.Unlock()
			continue
		}

		if state.serverAckSeq > 0 && state.clientAckSeq >= state.serverAckSeq {
			conn.readMessage = conn.readMessage[1:]
			delete(conn.readMessageSeq, msg.Id)
			conn.messageMu.Unlock()

			s.Infof("message ack RigorAck success mid: %v", msg.Id)
			if !s.dispatchMessage(conn, msg) {
				return
			}
			continue
		}

		if state.serverAckSeq == 0 {
			state.serverAckSeq = 1
			state.ackTime = time.Now()
			conn.messageMu.Unlock()

			if err := s.Send(&Message{
				FrameType: FrameAck,
				Id:        msg.Id,
				AckSeq:    state.serverAckSeq,
			}, conn); err != nil {
				s.Infof("send ack error uid: %v mid: %v err: %v", conn.Uid, msg.Id, err)
			}
			continue
		}

		elapsed := time.Since(state.ackTime)
		if elapsed < s.opt.ackTimeout {
			conn.messageMu.Unlock()
			if !conn.waitAckEventOrTimer(s.opt.ackTimeout - elapsed) {
				return
			}
			continue
		}

		if state.errCount >= 3 {
			conn.readMessage = conn.readMessage[1:]
			delete(conn.readMessageSeq, msg.Id)
			conn.messageMu.Unlock()
			s.Errorf("message ack RigorAck retry exceeded uid: %v mid: %v", conn.Uid, msg.Id)
			// 明确告知客户端该消息已放弃，客户端可据此重发，
			// 而不是无限等待一个永远不会到来的确认。
			if err := s.Send(&Message{
				FrameType: FrameErr,
				Id:        msg.Id,
				Data:      "ack retry exceeded, message dropped",
			}, conn); err != nil {
				s.Infof("send ack-drop notice error uid: %v mid: %v err: %v", conn.Uid, msg.Id, err)
			}
			continue
		}
		state.errCount++
		state.ackTime = time.Now()
		conn.messageMu.Unlock()

		if err := s.Send(&Message{
			FrameType: FrameAck,
			Id:        msg.Id,
			AckSeq:    state.serverAckSeq,
		}, conn); err != nil {
			s.Infof("send ack error uid: %v mid: %v err: %v", conn.Uid, msg.Id, err)
		}
	}
}

func (s *Server) ServerWs(w http.ResponseWriter, r *http.Request) {
	s.lifecycleMu.Lock()
	if s.stopping {
		s.lifecycleMu.Unlock()
		http.Error(w, "server is shutting down", http.StatusServiceUnavailable)
		return
	}
	s.wg.Add(1)
	s.lifecycleMu.Unlock()

	handedOff := false
	defer func() {
		if rec := recover(); rec != nil {
			s.Errorf("server handler ws panic: %v", rec)
		}
		if !handedOff {
			s.wg.Done()
		}
	}()
	// Authenticate before the HTTP upgrade: an unauthenticated request must
	// not consume a WebSocket handshake, its buffers or its watchdog.
	if !s.authentication.Auth(w, r) {
		http.Error(w, "auth failed", http.StatusUnauthorized)
		return
	}
	conn := NewConn(s, w, r)
	if conn == nil {
		return
	}
	s.addConn(conn, r)
	conn.Start()

	handedOff = true
	go func() {
		defer s.wg.Done()
		defer func() {
			if rec := recover(); rec != nil {
				s.Errorf("websocket handler conn panic uid: %v panic: %v", conn.Uid, rec)
			}
		}()
		s.handlerConn(conn)
	}()
}

// handlerWrite is a single serial worker per connection. Messages are never
// handled in a goroutine-per-message fashion, so order is preserved and the
// number of goroutines is bounded by the number of connections.
func (s *Server) handlerWrite(conn *Conn) {
	for {
		select {
		case <-conn.done:
			return
		case msg, ok := <-conn.messageChan:
			if !ok {
				return
			}
			s.dispatchMessage(conn, msg)
		}
	}
}

func (s *Server) outboundWritePump(conn *Conn) {
	consecutiveTimeouts := 0
	for {
		select {
		case <-conn.done:
			return
		case data := <-conn.outbound:
			conn.outboundBytes.Add(-int64(len(data)))
			err := conn.writeFrame(websocket.TextMessage, data)
			if err != nil {
				var networkError net.Error
				if errors.As(err, &networkError) && networkError.Timeout() {
					consecutiveTimeouts++
					if consecutiveTimeouts < 2 {
						continue
					}
				}
				s.Close(conn)
				wsSlowConnections.Inc("write")
				return
			}
			consecutiveTimeouts = 0

			// 快速排空已缓冲的待发送帧，减少进入 select 频次
			drained := 0
			for drained < 16 {
				select {
				case nextData := <-conn.outbound:
					conn.outboundBytes.Add(-int64(len(nextData)))
					if err := conn.writeFrame(websocket.TextMessage, nextData); err != nil {
						s.Close(conn)
						wsSlowConnections.Inc("write")
						return
					}
					drained++
				default:
					drained = 16
				}
			}
		}
	}
}

func (s *Server) dispatchMessage(conn *Conn, msg *Message) (alive bool) {
	alive = true
	defer func() {
		if rec := recover(); rec != nil {
			s.Errorf("websocket message handler panic uid: %v method: %v panic: %v", conn.Uid, msg.Method, rec)
		}
	}()
	if conn.Closed() {
		return false
	}

	switch msg.FrameType {
	case FramePing:
		_ = s.Send(&Message{FrameType: FramePing}, conn)
		return true
	case FrameErr:
		s.Infof("client error frame uid: %v data: %v", conn.Uid, msg.Data)
		return true
	case FrameData, FrameNoAck:
		s.RLock()
		handler := s.routes[msg.Method]
		s.RUnlock()
		if handler == nil {
			_ = s.Send(&Message{
				FrameType: FrameData,
				Data:      fmt.Sprintf("method %s not found", msg.Method),
			}, conn)
			return true
		}
		handler(s, conn, msg)
		return true
	default:
		_ = s.Send(NewErrMessage(fmt.Errorf("unsupported frame type %d", msg.FrameType)), conn)
		return true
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
	if err != nil {
		return err
	}
	wsFanoutSize.Observe(int64(len(conns)))

	if len(conns) <= 256 {
		var firstErr error
		for _, conn := range conns {
			if conn == nil || conn.Closed() {
				continue
			}
			if err = conn.enqueueOutbound(data); err != nil {
				reason := "queue"
				if errors.Is(err, ErrOutboundBytesFull) {
					reason = "bytes"
				}
				wsSlowConnections.Inc(reason)
				if firstErr == nil {
					firstErr = err
				}
				go s.Close(conn)
				continue
			}
		}
		return firstErr
	}

	numWorkers := len(s.fanoutWorkers)
	if numWorkers == 0 {
		return nil
	}
	chunkSize := (len(conns) + numWorkers - 1) / numWorkers
	doneChan := make(chan struct{}, numWorkers)
	activeWorkers := 0

	for w := 0; w < numWorkers; w++ {
		start := w * chunkSize
		if start >= len(conns) {
			break
		}
		end := start + chunkSize
		if end > len(conns) {
			end = len(conns)
		}
		activeWorkers++
		s.fanoutWorkers[w] <- fanoutTask{
			data:  data,
			conns: conns[start:end],
			done:  doneChan,
		}
	}
	for i := 0; i < activeWorkers; i++ {
		<-doneChan
	}
	return nil
}

// SendGroupFanout broadcasts a message to an immutable slice of group connections
// in parallel using fixed resident Shard Workers.
func (s *Server) SendGroupFanout(msg interface{}, excludeUID string, conns []*Conn) error {
	if len(conns) == 0 {
		return nil
	}
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	wsFanoutSize.Observe(int64(len(conns)))

	numWorkers := len(s.fanoutWorkers)
	if numWorkers == 0 || len(conns) <= 64 {
		for _, conn := range conns {
			if conn == nil || conn.Closed() || (excludeUID != "" && conn.Uid == excludeUID) {
				continue
			}
			_ = conn.enqueueOutbound(data)
		}
		return nil
	}

	chunkSize := (len(conns) + numWorkers - 1) / numWorkers
	doneChan := make(chan struct{}, numWorkers)
	activeWorkers := 0

	for w := 0; w < numWorkers; w++ {
		start := w * chunkSize
		if start >= len(conns) {
			break
		}
		end := start + chunkSize
		if end > len(conns) {
			end = len(conns)
		}
		activeWorkers++
		s.fanoutWorkers[w] <- fanoutTask{
			data:   data,
			conns:  conns[start:end],
			sendID: excludeUID,
			done:   doneChan,
		}
	}
	for i := 0; i < activeWorkers; i++ {
		<-doneChan
	}
	return nil
}

func (s *Server) addConn(conn *Conn, req *http.Request) {
	uid := s.authentication.UserId(req)
	conn.Uid = uid
	conn.SessionID = newSessionID()

	s.RWMutex.Lock()
	oldConn := s.userToConn[uid]
	if oldConn != nil && oldConn != conn {
		delete(s.connToUser, oldConn)
		s.removeSubscriptionsLocked(oldConn)
	}
	s.connToUser[conn] = uid
	s.userToConn[uid] = conn
	wsConnections.Inc()
	s.RWMutex.Unlock()

	if oldConn != nil && oldConn != conn {
		s.disconnect(oldConn, uid)
		_ = oldConn.Close()
	}
	if uid != "" {
		if s.opt.onConnect != nil {
			go s.opt.onConnect(uid, conn.SessionID)
		}
		if s.opt.onConnection != nil {
			go s.opt.onConnection(conn)
		}
	}
}

func newSessionID() string {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return fmt.Sprintf("fallback-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(value[:])
}

func (s *Server) disconnect(conn *Conn, uid string) {
	if uid == "" {
		return
	}
	conn.disconnectOnce.Do(func() {
		wsConnections.Dec()
		if s.opt.onDisconnect != nil {
			s.opt.onDisconnect(uid, conn.SessionID)
		}
	})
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
		if c, ok := s.userToConn[uid]; ok && c != nil && !c.Closed() {
			res = append(res, c)
		}
	}
	return res
}

func (s *Server) GetUsers(conns ...*Conn) []string {
	s.RWMutex.RLock()
	defer s.RWMutex.RUnlock()
	var res []string
	if len(conns) == 0 {
		res = make([]string, 0, len(s.connToUser))
		for _, uid := range s.connToUser {
			if uid != "" {
				res = append(res, uid)
			}
		}
		return res
	}
	res = make([]string, 0, len(conns))
	for _, conn := range conns {
		if uid, ok := s.connToUser[conn]; ok && uid != "" {
			res = append(res, uid)
		}
	}
	return res
}

func (s *Server) Close(conn *Conn) {
	if conn == nil {
		return
	}
	s.RWMutex.Lock()
	uid := s.connToUser[conn]
	delete(s.connToUser, conn)
	s.removeSubscriptionsLocked(conn)
	if uid != "" && s.userToConn[uid] == conn {
		delete(s.userToConn, uid)
	}
	s.RWMutex.Unlock()
	s.disconnect(conn, uid)
	_ = conn.Close()
}

func (s *Server) refreshGroupSnapshotLocked(groupID string) {
	connections := s.groupToConn[groupID]
	conns := make([]*Conn, 0, len(connections))
	for conn := range connections {
		if !conn.Closed() {
			conns = append(conns, conn)
		}
	}
	ptr, ok := s.groupSnapshots[groupID]
	if !ok {
		ptr = new(atomic.Pointer[[]*Conn])
		s.groupSnapshots[groupID] = ptr
	}
	ptr.Store(&conns)
}

func (s *Server) GroupConnsSnapshot(groupID string) []*Conn {
	s.RLock()
	ptr := s.groupSnapshots[groupID]
	s.RUnlock()
	if ptr == nil {
		return nil
	}
	snap := ptr.Load()
	if snap == nil {
		return nil
	}
	return *snap
}

func (s *Server) SubscribeGroups(conn *Conn, groupIDs ...string) {
	if conn == nil || conn.Closed() {
		return
	}
	s.Lock()
	defer s.Unlock()
	groups := s.connToGroups[conn]
	if groups == nil {
		groups = make(map[string]struct{})
		s.connToGroups[conn] = groups
	}
	for _, groupID := range groupIDs {
		if groupID == "" {
			continue
		}
		groups[groupID] = struct{}{}
		connections := s.groupToConn[groupID]
		if connections == nil {
			connections = make(map[*Conn]struct{})
			s.groupToConn[groupID] = connections
		}
		connections[conn] = struct{}{}
		s.refreshGroupSnapshotLocked(groupID)
	}
}

func (s *Server) UnsubscribeGroup(conn *Conn, groupID string) {
	s.Lock()
	defer s.Unlock()
	if groups := s.connToGroups[conn]; groups != nil {
		delete(groups, groupID)
	}
	if connections := s.groupToConn[groupID]; connections != nil {
		delete(connections, conn)
		if len(connections) == 0 {
			delete(s.groupToConn, groupID)
		}
		s.refreshGroupSnapshotLocked(groupID)
	}
}

func (s *Server) GroupConns(groupID string) []*Conn {
	return s.GroupConnsSnapshot(groupID)
}

func (s *Server) GroupVersion(groupID string) int64 {
	s.RLock()
	defer s.RUnlock()
	return s.groupVersions[groupID]
}

func (s *Server) SetGroupVersion(groupID string, version int64) {
	s.Lock()
	if version > s.groupVersions[groupID] {
		s.groupVersions[groupID] = version
	}
	s.Unlock()
}

func (s *Server) SetGroupSnapshot(groupID string, userIDs []string, version int64) {
	users := make(map[string]struct{}, len(userIDs))
	for _, userID := range userIDs {
		users[userID] = struct{}{}
	}
	s.Lock()
	defer s.Unlock()
	for conn := range s.groupToConn[groupID] {
		if groups := s.connToGroups[conn]; groups != nil {
			delete(groups, groupID)
		}
	}
	connections := make(map[*Conn]struct{})
	for userID := range users {
		if conn := s.userToConn[userID]; conn != nil && !conn.Closed() {
			connections[conn] = struct{}{}
			groups := s.connToGroups[conn]
			if groups == nil {
				groups = make(map[string]struct{})
				s.connToGroups[conn] = groups
			}
			groups[groupID] = struct{}{}
		}
	}
	if len(connections) == 0 {
		delete(s.groupToConn, groupID)
	} else {
		s.groupToConn[groupID] = connections
	}
	s.refreshGroupSnapshotLocked(groupID)
	if version > s.groupVersions[groupID] {
		s.groupVersions[groupID] = version
	}
}

func (s *Server) removeSubscriptionsLocked(conn *Conn) {
	for groupID := range s.connToGroups[conn] {
		if connections := s.groupToConn[groupID]; connections != nil {
			delete(connections, conn)
			if len(connections) == 0 {
				delete(s.groupToConn, groupID)
			}
			s.refreshGroupSnapshotLocked(groupID)
		}
	}
	delete(s.connToGroups, conn)
}

func (s *Server) handlerConn(conn *Conn) {
	uids := s.GetUsers(conn)
	if len(uids) > 0 {
		conn.Uid = uids[0]
	}

	var children sync.WaitGroup
	children.Add(1)
	go func() {
		defer children.Done()
		s.outboundWritePump(conn)
	}()
	children.Add(1)
	go func() {
		defer children.Done()
		s.handlerWrite(conn)
	}()
	if s.isAck(nil) {
		children.Add(1)
		go func() {
			defer children.Done()
			s.readAck(conn)
		}()
	}

	defer func() {
		s.Close(conn)
		children.Wait()
	}()

	for {
		if s.opt.readTimeout > 0 {
			_ = conn.SetReadDeadline(time.Now().Add(s.opt.readTimeout))
		}
		_, data, err := conn.ReadMessage()
		if err != nil {
			if !errors.Is(err, websocket.ErrCloseSent) {
				s.Errorf("websocket read message error uid: %v err: %v", conn.Uid, err)
			}
			return
		}
		var message Message
		if err = json.Unmarshal(data, &message); err != nil {
			_ = s.Send(NewErrMessage(fmt.Errorf("invalid message: %v", err)), conn)
			return
		}
		if s.isAck(&message) {
			if err := conn.appendMsgMq(&message); err != nil {
				s.Infof("reject ack frame uid: %v err: %v", conn.Uid, err)
				_ = s.Send(NewErrMessage(err), conn)
				if errors.Is(err, ErrAckQueueFull) || errors.Is(err, ErrMessageQueueFull) {
					return
				}
			}
			continue
		}

		if err := conn.enqueueMessage(&message); err != nil {
			s.Infof("enqueue message error uid: %v err: %v", conn.Uid, err)
			_ = s.Send(NewErrMessage(err), conn)
			if errors.Is(err, ErrMessageQueueFull) {
				return
			}
			return
		}
	}
}

// isAck reports whether the frame should be managed by the ACK state
// machine. Only Data frames wait for an ACK; Ack/Ping/Err/NoAck frames are
// explicitly routed elsewhere.
func (s *Server) isAck(msg *Message) bool {
	if msg == nil {
		return s.opt.ack != NoAck
	}
	return s.opt.ack != NoAck && msg.FrameType == FrameData
}

func (s *Server) Start() error {
	s.startOnce.Do(func() {
		s.Info("websocket server start")
	})
	if s.opt.tlsCertFile != "" && s.opt.tlsKeyFile != "" {
		return s.httpServer.ListenAndServeTLS(s.opt.tlsCertFile, s.opt.tlsKeyFile)
	}
	return s.httpServer.ListenAndServe()
}

func (s *Server) Stop() {
	s.stopOnce.Do(func() {
		s.lifecycleMu.Lock()
		s.stopping = true
		s.lifecycleMu.Unlock()
		if s.fanoutDone != nil {
			close(s.fanoutDone)
		}
		s.Info("websocket server stopping")

		s.RWMutex.RLock()
		conns := make([]*Conn, 0, len(s.connToUser))
		for conn := range s.connToUser {
			conns = append(conns, conn)
		}
		s.RWMutex.RUnlock()
		for _, conn := range conns {
			s.Close(conn)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.httpServer.Shutdown(ctx); err != nil {
			s.Infof("http server shutdown err: %v", err)
		}

		done := make(chan struct{})
		go func() {
			s.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			s.Errorf("websocket server stop: background goroutines did not exit in time")
		}
		s.Info("websocket server stopped")
	})
}
