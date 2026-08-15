package msgTransfer

import (
	"sync"
	"time"

	"easy-chat/ccg-chat/apps/im/ws/ws"
	"easy-chat/ccg-chat/pkg/constants"
	"github.com/zeromicro/go-zero/core/logx"
)

type groupMsgRead struct {
	mu             sync.Mutex
	conversationId string
	push           *ws.Push
	pushChan       chan *ws.Push
	count          int
	pushTime       time.Time
	done           chan struct{}
}

func newGroupMsgRead(push *ws.Push, pushChan chan *ws.Push) *groupMsgRead {
	g := &groupMsgRead{
		conversationId: push.ConversationId,
		push:           push,
		pushChan:       pushChan,
		count:          1,
		pushTime:       time.Now(),
		done:           make(chan struct{}),
	}
	go g.transfer()
	return g
}

func (g *groupMsgRead) transfer() {
	checkInterval := GroupMsgReadRecordsDelayTime / 4
	if checkInterval <= 0 {
		checkInterval = 250 * time.Millisecond
	}
	if checkInterval > time.Second {
		checkInterval = time.Second
	}
	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-g.done:
			return
		case <-ticker.C:
			g.mu.Lock()
			var pushData *ws.Push
			if g.push != nil && (g.count >= GroupMsgReadRecordsMaxCount ||
				time.Since(g.pushTime) >= GroupMsgReadRecordsDelayTime) {
				pushData = g.push
				g.push = nil
				g.count = 0
				g.pushTime = time.Now()
			}
			isIdle := g.isIdle()
			g.mu.Unlock()

			if pushData != nil {
				g.send(pushData)
			}
			if isIdle {
				g.send(&ws.Push{
					ChatType:       constants.GroupChatType,
					ConversationId: g.conversationId,
				})
			}
		}
	}
}

func (g *groupMsgRead) send(push *ws.Push) {
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case g.pushChan <- push:
	case <-g.done:
	case <-timer.C:
		logx.Infof("groupMsgRead send timeout conversation: %s", g.conversationId)
	}
}

func (g *groupMsgRead) margePush(push *ws.Push) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.push == nil {
		g.push = push
	}
	g.count++
	g.pushTime = time.Now()
	if g.push.ReadRecords == nil {
		g.push.ReadRecords = make(map[string]string, len(push.ReadRecords))
	}
	for msgId, readRecord := range push.ReadRecords {
		g.push.ReadRecords[msgId] = readRecord
	}
}

func (g *groupMsgRead) IsIdle() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.isIdle()
}

func (g *groupMsgRead) isIdle() bool {
	return time.Since(g.pushTime) >= GroupMsgReadRecordsDelayTime && g.push == nil && g.count == 0
}

func (g *groupMsgRead) clear() {
	g.mu.Lock()
	g.push = nil
	g.count = 0
	g.mu.Unlock()
	select {
	case <-g.done:
	default:
		close(g.done)
	}
}
