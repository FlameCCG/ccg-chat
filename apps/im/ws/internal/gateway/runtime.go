package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"ccg-chat/apps/im/ws/internal/svc"
	"ccg-chat/apps/im/ws/websocket"
	"ccg-chat/apps/im/ws/ws"
	"ccg-chat/apps/social/rpc/socialclient"
	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/imcontract"
	"ccg-chat/pkg/kafkax"
	"github.com/zeromicro/go-zero/core/logx"
)

const groupReloadTimeout = 5 * time.Second

type Runtime struct {
	svcCtx             *svc.ServiceContext
	server             *websocket.Server
	deliveryConsumer   *kafkax.Consumer
	membershipConsumer *kafkax.Consumer
	deduper            *eventDeduper
	cancel             context.CancelFunc
	wg                 sync.WaitGroup
	fanoutChan         chan imcontract.DeliveryEvent
	readCursorChan     chan imcontract.ReadCursorAdvanced
	subscribeChan      chan *websocket.Conn
}

func New(svcCtx *svc.ServiceContext, server *websocket.Server) (*Runtime, error) {
	if svcCtx.Config.NodeID == "" {
		return nil, errors.New("gateway NodeID is required")
	}
	runtime := &Runtime{
		svcCtx:         svcCtx,
		server:         server,
		deduper:        newEventDeduper(100_000, 10*time.Minute),
		fanoutChan:     make(chan imcontract.DeliveryEvent, 2048),
		readCursorChan: make(chan imcontract.ReadCursorAdvanced, 1024),
		subscribeChan:  make(chan *websocket.Conn, 20000),
	}
	deliveryConsumer, err := kafkax.NewConsumer(kafkax.ConsumerConfig{
		Brokers: svcCtx.Config.Kafka.Brokers, GroupID: "im-gateway-delivery-v2-" + svcCtx.Config.NodeID,
		Topics:           []string{svcCtx.Config.Kafka.DeliveryTopic},
		DeadLetterTopics: map[string]string{svcCtx.Config.Kafka.DeliveryTopic: svcCtx.Config.Kafka.DeliveryDeadLetter},
		Concurrency:      4,
		QueueCapacity:    256, Handler: runtime.handleDelivery,
	})
	if err != nil {
		return nil, err
	}
	membershipConsumer, err := kafkax.NewConsumer(kafkax.ConsumerConfig{
		Brokers: svcCtx.Config.Kafka.Brokers, GroupID: "im-gateway-membership-v2-" + svcCtx.Config.NodeID,
		Topics:           []string{svcCtx.Config.Kafka.MembershipTopic},
		DeadLetterTopics: map[string]string{svcCtx.Config.Kafka.MembershipTopic: svcCtx.Config.Kafka.MembershipDeadLetter},
		QueueCapacity:    256, Handler: runtime.handleMembership,
	})
	if err != nil {
		_ = deliveryConsumer.Close()
		return nil, err
	}
	runtime.deliveryConsumer = deliveryConsumer
	runtime.membershipConsumer = membershipConsumer
	return runtime, nil
}

func (r *Runtime) Start(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	r.cancel = cancel
	errorsCh := make(chan error, 2)
	r.wg.Add(4)
	go r.runConsumer(runCtx, r.deliveryConsumer, errorsCh)
	go r.runConsumer(runCtx, r.membershipConsumer, errorsCh)
	go r.runFanoutLoop(runCtx)
	go r.runReadCursorLoop(runCtx)
	for i := 0; i < 64; i++ {
		r.wg.Add(1)
		go r.runSubscribeWorker(runCtx)
	}
	go func() {
		r.wg.Wait()
		close(errorsCh)
	}()

	go func() {
		for err := range errorsCh {
			if err != nil && runCtx.Err() == nil {
				logx.Errorf("gateway kafka consumer stopped: %v", err)
			}
		}
	}()
	return nil
}

func (r *Runtime) runFanoutLoop(ctx context.Context) {
	defer r.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-r.fanoutChan:
			if !ok {
				return
			}
			chatTypeLabel := strconv.Itoa(int(event.ChatType))
			r.fanoutPush(ctx, &event, chatTypeLabel)
		}
	}
}

func (r *Runtime) runReadCursorLoop(ctx context.Context) {
	defer r.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-r.readCursorChan:
			if !ok {
				return
			}
			r.doDeliverReadCursor(&event)
		}
	}
}

func (r *Runtime) runConsumer(ctx context.Context, consumer *kafkax.Consumer, errorsCh chan<- error) {
	defer r.wg.Done()
	errorsCh <- consumer.Run(ctx)
}

func (r *Runtime) Stop() {
	if r == nil {
		return
	}
	if r.cancel != nil {
		r.cancel()
	}
	_ = r.deliveryConsumer.Close()
	_ = r.membershipConsumer.Close()
	r.wg.Wait()
}

func (r *Runtime) runSubscribeWorker(ctx context.Context) {
	defer r.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case conn, ok := <-r.subscribeChan:
			if !ok {
				return
			}
			r.doSubscribeUser(ctx, conn)
		}
	}
}

func (r *Runtime) SubscribeUser(conn *websocket.Conn) {
	if conn == nil || conn.Closed() {
		return
	}
	select {
	case r.subscribeChan <- conn:
	default:
		go r.doSubscribeUser(context.Background(), conn)
	}
}

func (r *Runtime) doSubscribeUser(ctx context.Context, conn *websocket.Conn) {
	if conn == nil || conn.Closed() {
		return
	}
	reqCtx, cancel := context.WithTimeout(ctx, groupReloadTimeout)
	defer cancel()
	response, err := r.svcCtx.Social.ListUserGroupIDs(reqCtx, &socialclient.ListUserGroupIDsReq{UserId: conn.Uid})
	if err != nil {
		logx.Errorf("load user group subscriptions uid=%s err=%v", conn.Uid, err)
		return
	}
	if len(response.GetGroupIds()) > 0 {
		r.server.SubscribeGroups(conn, response.GetGroupIds()...)
		for _, gid := range response.GetGroupIds() {
			r.svcCtx.SetGroupMemberCache(gid, conn.Uid, true, 1)
		}
	}
}

func (r *Runtime) handleDelivery(ctx context.Context, record kafkax.Record) error {
	var event imcontract.DeliveryEvent
	if err := json.Unmarshal(record.Value, &event); err != nil {
		return kafkax.Permanent(fmt.Errorf("decoding delivery event: %w", err))
	}
	if event.EventID == "" || event.ConversationID == "" || string(record.Key) != event.ConversationID {
		return kafkax.Permanent(errors.New("invalid delivery event identity or key"))
	}
	if r.deduper.Seen(event.EventID) {
		return nil
	}
	if event.MessageID != "" {
		r.deliverMessage(ctx, event)
	} else {
		var readEvent imcontract.ReadCursorAdvanced
		if err := json.Unmarshal(record.Value, &readEvent); err != nil {
			return kafkax.Permanent(fmt.Errorf("decoding read cursor event: %w", err))
		}
		r.deliverReadCursor(readEvent)
	}
	r.deduper.Mark(event.EventID)
	return nil
}

func (r *Runtime) deliverMessage(ctx context.Context, event imcontract.DeliveryEvent) {
	chatTypeLabel := strconv.Itoa(int(event.ChatType))
	if event.SendTime > 0 {
		elapsed := time.Since(time.Unix(0, event.SendTime))
		persistedLatency.Observe(elapsed.Milliseconds(), chatTypeLabel)
	}
	// 1. 直流通道路由：立即向发送者回写 persisted 确认帧
	if sender := r.server.GetConn(event.SendID); sender != nil {
		_ = r.server.Send(&websocket.Message{
			FrameType: websocket.FrameData, Method: "conversation.persisted",
			Data: ws.ChatReceipt{
				ClientMsgId: event.ClientMsgID, ConversationId: event.ConversationID,
				SendId: event.SendID, MsgId: event.MessageID, Seq: event.Sequence, Status: "persisted",
			},
		}, sender)
	}

	// 2. 扇出流水线路由：进入单顺序 FIFO 扇出队列，严格保证消息顺序并与回执解耦
	if r.fanoutChan != nil {
		select {
		case r.fanoutChan <- event:
		default:
			r.fanoutPush(ctx, &event, chatTypeLabel)
		}
	} else {
		r.fanoutPush(ctx, &event, chatTypeLabel)
	}
}

func (r *Runtime) fanoutPush(ctx context.Context, event *imcontract.DeliveryEvent, chatTypeLabel string) {
	push := &websocket.Message{
		FrameType: websocket.FrameData, Method: "push", FormId: event.SendID,
		Data: &ws.Chat{
			ConversationId: event.ConversationID, ChatType: event.ChatType, SendId: event.SendID,
			RecvId: event.RecvID, SendTime: event.SendTime,
			Msg: ws.Msg{MsgId: event.MessageID, MType: event.MessageType, Content: event.Content, Seq: event.Sequence},
		},
	}
	switch event.ChatType {
	case constants.SingleChatType:
		if receiver := r.server.GetConn(event.RecvID); receiver != nil {
			_ = r.server.Send(push, receiver)
		}
	case constants.GroupChatType:
		fanoutStarted := time.Now()
		connections := r.server.GroupConnsSnapshot(event.ConversationID)
		if len(connections) == 0 && r.server.GroupVersion(event.ConversationID) < event.MemberVersion {
			if err := r.reloadGroup(ctx, event.ConversationID); err != nil {
				logx.Errorf("skip realtime group delivery conversation=%s seq=%d err=%v", event.ConversationID, event.Sequence, err)
				return
			}
			connections = r.server.GroupConnsSnapshot(event.ConversationID)
		}
		_ = r.server.SendGroupFanout(push, event.SendID, connections)
		groupFanoutDuration.Observe(time.Since(fanoutStarted).Milliseconds())
	}
	if event.SendTime > 0 {
		deliveredLatency.Observe(time.Since(time.Unix(0, event.SendTime)).Milliseconds(), chatTypeLabel)
	}
}

func (r *Runtime) deliverReadCursor(event imcontract.ReadCursorAdvanced) {
	if r.readCursorChan != nil {
		select {
		case r.readCursorChan <- event:
		default:
			r.doDeliverReadCursor(&event)
		}
	} else {
		r.doDeliverReadCursor(&event)
	}
}

func (r *Runtime) doDeliverReadCursor(event *imcontract.ReadCursorAdvanced) {
	message := &websocket.Message{
		FrameType: websocket.FrameData, Method: "conversation.readCursorAdvanced",
		Data: ws.ReadCursorAdvanced{
			ConversationId: event.ConversationID, UserId: event.UserID, LastReadSeq: event.LastReadSeq,
		},
	}
	if event.ChatType == constants.GroupChatType {
		_ = r.server.Send(message, r.server.GroupConns(event.ConversationID)...)
		return
	}
	parts := strings.SplitN(event.ConversationID, "_", 2)
	if len(parts) == 2 {
		_ = r.server.SendByUserId(message, parts...)
	}
}

func (r *Runtime) handleMembership(ctx context.Context, record kafkax.Record) error {
	var event imcontract.MembershipEvent
	if err := json.Unmarshal(record.Value, &event); err != nil {
		return kafkax.Permanent(fmt.Errorf("decoding membership event: %w", err))
	}
	if event.EventID == "" || event.GroupID == "" || event.UserID == "" || string(record.Key) != event.GroupID {
		return kafkax.Permanent(errors.New("invalid membership event identity or key"))
	}
	if event.EventType != imcontract.MembershipEventJoined && event.EventType != imcontract.MembershipEventRemoved {
		return kafkax.Permanent(fmt.Errorf("unsupported membership event type %q", event.EventType))
	}
	if r.deduper.Seen(event.EventID) {
		return nil
	}
	r.svcCtx.InvalidateGroupMembership(event.GroupID, event.UserID)
	currentVersion := r.server.GroupVersion(event.GroupID)
	if currentVersion == 0 || event.MemberVersion != currentVersion+1 {
		if err := r.reloadGroup(ctx, event.GroupID); err != nil {
			logx.Errorf("defer membership snapshot group=%s version=%d err=%v", event.GroupID, event.MemberVersion, err)
			r.deduper.Mark(event.EventID)
			return nil
		}
	} else if conn := r.server.GetConn(event.UserID); conn != nil {
		switch event.EventType {
		case imcontract.MembershipEventJoined:
			r.server.SubscribeGroups(conn, event.GroupID)
		case imcontract.MembershipEventRemoved:
			r.server.UnsubscribeGroup(conn, event.GroupID)
		}
		r.server.SetGroupVersion(event.GroupID, event.MemberVersion)
	}
	r.deduper.Mark(event.EventID)
	return nil
}

func (r *Runtime) reloadGroup(ctx context.Context, groupID string) error {
	reloadCtx, cancel := context.WithTimeout(ctx, groupReloadTimeout)
	defer cancel()
	response, err := r.svcCtx.Social.ListGroupMemberIDs(reloadCtx, &socialclient.ListGroupMemberIDsReq{GroupId: groupID})
	if err != nil {
		return err
	}
	r.server.SetGroupSnapshot(groupID, response.GetUserIds(), response.GetMemberVersion())
	return nil
}

type eventDeduper struct {
	mu       sync.Mutex
	events   map[string]time.Time
	capacity int
	ttl      time.Duration
}

func newEventDeduper(capacity int, ttl time.Duration) *eventDeduper {
	return &eventDeduper{events: make(map[string]time.Time), capacity: capacity, ttl: ttl}
}

func (d *eventDeduper) Seen(eventID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	expires, ok := d.events[eventID]
	if ok && time.Now().Before(expires) {
		return true
	}
	delete(d.events, eventID)
	return false
}

func (d *eventDeduper) Mark(eventID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	if len(d.events) >= d.capacity {
		for id, expires := range d.events {
			if now.After(expires) || len(d.events) >= d.capacity {
				delete(d.events, id)
			}
			if len(d.events) < d.capacity {
				break
			}
		}
	}
	d.events[eventID] = now.Add(d.ttl)
}
