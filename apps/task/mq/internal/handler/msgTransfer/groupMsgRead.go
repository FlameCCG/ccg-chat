package msgTransfer

import (
	"easy-chat/ccg-chat/apps/im/ws/ws"
	"easy-chat/ccg-chat/pkg/constants"
	"github.com/zeromicro/go-zero/core/logx"
	"sync"
	"time"
)

type groupMsgRead struct {
	mu             sync.Mutex
	conversationId string
	push           *ws.Push
	pushChan       chan *ws.Push
	count          int
	// 上次的推送时间
	pushTime time.Time
	done     chan struct{}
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
	// 使用 Ticker 进行周期性检查，避免了 busy-wait 循环，可以优雅地退出。
	// 检查周期可以设置得比总延迟短，以保证及时响应数量变化。
	checkInterval := GroupMsgReadRecordsDelayTime / 4
	if checkInterval > 1*time.Second {
		checkInterval = 1 * time.Second
	}
	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-g.done:
			// clear() 被调用，goroutine 退出
			logx.Infof("groupMsgRead for conversation %s received done signal, exiting.", g.conversationId)
			return

		case <-ticker.C:
			g.mu.Lock()

			var (
				pushData   *ws.Push
				shouldPush bool
				isIdleNow  bool
			)

			// 检查是否有待推送的消息
			if g.push != nil {
				// 条件1: 数量达到上限
				if g.count >= GroupMsgReadRecordsMaxCount {
					shouldPush = true
					logx.Infof("Conversation %s: max count reached.", g.conversationId)
				}
				// 条件2: 等待超时
				if !shouldPush && time.Since(g.pushTime) >= GroupMsgReadRecordsDelayTime {
					shouldPush = true
					logx.Infof("Conversation %s: timeout reached.", g.conversationId)
				}

				if shouldPush {
					pushData = g.push
					g.push = nil
					g.count = 0
					g.pushTime = time.Now()
				}
			}

			// 在所有推送逻辑之后，检查是否进入空闲状态
			// isIdle 的逻辑是：超时、没有待推送消息、计数为0
			if g.isIdle() {
				isIdleNow = true
			}

			g.mu.Unlock()

			// 在锁外执行 channel 操作
			if shouldPush && pushData != nil {
				logx.Infof("Pushing merged message for conversation %s", pushData.ConversationId)
				g.pushChan <- pushData
			}

			if isIdleNow {
				logx.Infof("Conversation %s is idle, signaling for cleanup.", g.conversationId)
				// 使得 msgReadTransfer 可以接收到信号并清理这个 groupMsgRead 实例
				g.pushChan <- &ws.Push{
					ChatType:       constants.GroupChatType,
					ConversationId: g.conversationId,
				}
				// 发送空闲信号后，这个 goroutine 的使命就完成了。
				// 父级会调用 clear()，然后下一次 select 就会进入 <-g.done 分支退出。
			}
		}
	}
}

func (g *groupMsgRead) margePush(push *ws.Push) {
	g.mu.Lock()
	defer g.mu.Unlock()

	// 如果是第一次合并，或者上次的已经推送了
	if g.push == nil {
		g.push = push
	}
	g.count++
	// 合并 ReadRecords
	for msgId, readRecord := range push.ReadRecords {
		g.push.ReadRecords[msgId] = readRecord
	}
}

func (g *groupMsgRead) IsIdle() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.isIdle()
}

// 判断是否空闲，无锁版本，供内部调用
func (g *groupMsgRead) isIdle() bool {
	// 核心判断：自上次活动以来是否已超过延迟时间，并且当前没有待处理任务
	return time.Since(g.pushTime) >= GroupMsgReadRecordsDelayTime && g.push == nil && g.count == 0
}

func (g *groupMsgRead) clear() {
	// 使用 select 来防止重复关闭 channel 导致的 panic
	select {
	case <-g.done:
		// 已经关闭了，什么也不做
		return
	default:
		// 关闭 channel，这将触发 transfer goroutine 的退出
		close(g.done)
	}
	g.push = nil
}
