package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	wsserver "ccg-chat/apps/im/ws/websocket"
	"ccg-chat/apps/im/ws/ws"
	"ccg-chat/pkg/constants"
	"ccg-chat/pkg/ctxdata"

	"github.com/gorilla/websocket"
)

type LatencyStats struct {
	buckets  [20000]uint64 // 0ms to 19999ms
	overflow uint64
	maxMs    int64
	count    uint64
}

func (l *LatencyStats) Record(d time.Duration) {
	ms := d.Milliseconds()
	if ms < 0 {
		ms = 0
	}
	atomic.AddUint64(&l.count, 1)
	if ms >= 20000 {
		atomic.AddUint64(&l.overflow, 1)
	} else {
		atomic.AddUint64(&l.buckets[ms], 1)
	}
	for {
		currMax := atomic.LoadInt64(&l.maxMs)
		if ms <= currMax || atomic.CompareAndSwapInt64(&l.maxMs, currMax, ms) {
			break
		}
	}
}

func (l *LatencyStats) Quantiles() (p50, p90, p99, max int64, count int) {
	total := atomic.LoadUint64(&l.count)
	if total == 0 {
		return 0, 0, 0, 0, 0
	}
	target50 := uint64(float64(total) * 0.50)
	target90 := uint64(float64(total) * 0.90)
	target99 := uint64(float64(total) * 0.99)

	var cum uint64
	found50, found90, found99 := false, false, false
	for i := int64(0); i < 20000; i++ {
		cum += atomic.LoadUint64(&l.buckets[i])
		if !found50 && cum >= target50 {
			p50 = i
			found50 = true
		}
		if !found90 && cum >= target90 {
			p90 = i
			found90 = true
		}
		if !found99 && cum >= target99 {
			p99 = i
			found99 = true
			break
		}
	}
	max = atomic.LoadInt64(&l.maxMs)
	return p50, p90, p99, max, int(total)
}

type StripedLatencyStats struct {
	shards [64]LatencyStats
}

func (s *StripedLatencyStats) Record(shard int, d time.Duration) {
	s.shards[shard%64].Record(d)
}

func (s *StripedLatencyStats) Quantiles() (p50, p90, p99, max int64, count int) {
	var merged [20000]uint64
	var total uint64
	var maxMs int64
	for i := 0; i < 64; i++ {
		total += atomic.LoadUint64(&s.shards[i].count)
		currMax := atomic.LoadInt64(&s.shards[i].maxMs)
		if currMax > maxMs {
			maxMs = currMax
		}
		for b := 0; b < 20000; b++ {
			merged[b] += atomic.LoadUint64(&s.shards[i].buckets[b])
		}
	}
	if total == 0 {
		return 0, 0, 0, 0, 0
	}
	target50 := uint64(float64(total) * 0.50)
	target90 := uint64(float64(total) * 0.90)
	target99 := uint64(float64(total) * 0.99)

	var cum uint64
	found50, found90, found99 := false, false, false
	for i := int64(0); i < 20000; i++ {
		cum += merged[i]
		if !found50 && cum >= target50 {
			p50 = i
			found50 = true
		}
		if !found90 && cum >= target90 {
			p90 = i
			found90 = true
		}
		if !found99 && cum >= target99 {
			p99 = i
			found99 = true
			break
		}
	}
	return p50, p90, p99, maxMs, int(total)
}

type BenchReport struct {
	TotalSent         int64
	TotalAccepted     int64
	TotalPersisted    int64
	TotalDelivered    int64
	DuplicatePushes   int64
	DisorderedPushes  int64
	SlowDisconnected  int64
	ActiveConnections int64

	AcceptedStats  LatencyStats
	PersistedStats LatencyStats
	DeliveryStats  StripedLatencyStats
}

func main() {
	targetWS := flag.String("target-ws", "ws://127.0.0.1:10090/ws", "Target WebSocket URL")
	jwtSecret := flag.String("jwt-secret", "天地不仁以万物为刍狗", "JWT Secret Key")
	connections := flag.Int("connections", 10000, "Total client connections")
	groupID := flag.String("group-id", "group-bench-10k", "Group ID for benchmark broadcast")
	steadyRate := flag.Int("steady-rate", 20, "Steady message rate (msgs/sec)")
	burstRate := flag.Int("burst-rate", 50, "Burst message rate (msgs/sec)")
	steadyDuration := flag.Duration("steady-duration", 30*time.Minute, "Steady phase duration")
	burstDuration := flag.Duration("burst-duration", 5*time.Minute, "Burst phase duration")
	slowRatio := flag.Float64("slow-ratio", 0.01, "Ratio of slow clients (0.01 for 1%, 0.10 for 10%)")
	smoke := flag.Bool("smoke", false, "Run rapid 10s smoke test with 100 connections")
	reportInterval := flag.Duration("report-interval", 5*time.Second, "Report print interval")
	flag.Parse()

	if *smoke {
		*connections = 50
		*steadyDuration = 10 * time.Second
		*burstDuration = 5 * time.Second
		*reportInterval = 2 * time.Second
		fmt.Println("[CCG-Bench] Running in RAPID SMOKE TEST mode (50 connections)...")
	} else {
		fmt.Printf("[CCG-Bench] Starting 万人群聊高并发验收压测: %d 连接, 稳态 %d msg/s (%v), 突发 %d msg/s (%v)\n",
			*connections, *steadyRate, *steadyDuration, *burstRate, *burstDuration)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("\n[CCG-Bench] Received interrupt signal, stopping...")
		cancel()
	}()

	report := &BenchReport{}
	clientSendTimes := sync.Map{} // clientMsgId -> time.Time

	// 1. Establish Connections
	fmt.Printf("[CCG-Bench] Establishing %d WebSocket connections...\n", *connections)
	conns, slowConns := establishConnections(ctx, *targetWS, *jwtSecret, *connections, *slowRatio, report)
	totalEstablished := len(conns) + len(slowConns)
	fmt.Printf("[CCG-Bench] %d connections established (healthy: %d, slow: %d)\n",
		totalEstablished, len(conns), len(slowConns))

	if totalEstablished == 0 {
		fmt.Printf("\n[CCG-Bench] ❌ 错误：未能与目标 WebSocket 服务器 (%s) 建立任何连接！\n", *targetWS)
		fmt.Println("[CCG-Bench] 请检查：")
		fmt.Println("  1. 基础中间件是否已启动 (docker-compose up -d: MySQL, Mongo, Redis, Kafka, etcd)")
		fmt.Println("  2. IM WebSocket 网关服务是否已启动 (go run apps/im/ws/im.go -f apps/im/ws/etc/dev/im.yaml)")
		fmt.Println("  3. 任务与下游服务是否正常 (task-mq, social-rpc, im-rpc)")
		os.Exit(1)
	}

	// 2. Start Message Receivers
	var recvWg sync.WaitGroup
	for idx, c := range conns {
		recvWg.Add(1)
		go func(i int, conn *websocket.Conn) {
			defer recvWg.Done()
			runHealthyReceiver(ctx, conn, report, &clientSendTimes, i, true)
		}(idx, c)
	}

	for _, c := range slowConns {
		recvWg.Add(1)
		go func(conn *websocket.Conn) {
			defer recvWg.Done()
			runSlowReceiver(ctx, conn, report)
		}(c)
	}

	// 3. Start Sender with retry
	senderUID := "bench-sender-0"
	senderToken, _ := ctxdata.GetJwtToken(*jwtSecret, time.Now().Unix(), 86400, senderUID)
	var senderConn *websocket.Conn
	var senderErr error
	for attempt := 0; attempt < 10; attempt++ {
		dialCtx, dialCancel := context.WithTimeout(ctx, 5*time.Second)
		senderConn, _, senderErr = websocket.DefaultDialer.DialContext(dialCtx, *targetWS, http.Header{
			"Authorization": []string{"Bearer " + senderToken},
			"token":         []string{senderToken},
			"x-user-id":     []string{senderUID},
		})
		dialCancel()
		if senderErr == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if senderErr != nil {
		fmt.Printf("[CCG-Bench] Warning: could not connect standalone sender (%v), running receiver metrics only\n", senderErr)
	} else {
		defer senderConn.Close()
		recvWg.Add(1)
		go func() {
			defer recvWg.Done()
			runHealthyReceiver(ctx, senderConn, report, &clientSendTimes, 0, false)
		}()
	}

	// 4. Reporting Routine
	reportTicker := time.NewTicker(*reportInterval)
	defer reportTicker.Stop()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-reportTicker.C:
				printLiveReport(report)
			}
		}
	}()

	// 5. Run Traffic Phases
	if senderConn != nil {
		fmt.Println("[CCG-Bench] Warming up pipeline and waiting 5s for connection subscriptions to stabilize...")
		warmupMsg := &wsserver.Message{
			FrameType: wsserver.FrameData,
			Method:    "conversation.chat",
			Data: ws.Chat{
				ConversationId: *groupID,
				ChatType:       constants.GroupChatType,
				RecvId:         *groupID,
				ClientMsgId:    "warmup-" + strconv.FormatInt(time.Now().UnixNano(), 10),
				SendTime:       time.Now().UnixNano(),
				Msg: ws.Msg{
					MType:   constants.TextMType,
					Content: "warmup message",
				},
			},
		}
		_ = senderConn.WriteJSON(warmupMsg)
		time.Sleep(5 * time.Second)

		fmt.Printf("[CCG-Bench] Phase 1: Steady load (%d msg/s for %v)...\n", *steadyRate, *steadyDuration)
		runTrafficPhase(ctx, senderConn, *groupID, *steadyRate, *steadyDuration, report, &clientSendTimes)

		if ctx.Err() == nil {
			fmt.Printf("[CCG-Bench] Phase 2: Burst load (%d msg/s for %v)...\n", *burstRate, *burstDuration)
			runTrafficPhase(ctx, senderConn, *groupID, *burstRate, *burstDuration, report, &clientSendTimes)
		}
	}

	// Allow trailing messages to arrive
	time.Sleep(5 * time.Second)
	cancel()
	if senderConn != nil {
		_ = senderConn.Close()
	}
	for _, c := range conns {
		_ = c.Close()
	}
	for _, c := range slowConns {
		_ = c.Close()
	}
	recvWg.Wait()

	// 6. Final Evaluation
	printFinalSummary(report, *connections)
}

func establishConnections(ctx context.Context, targetWS, jwtSecret string, total int, slowRatio float64, report *BenchReport) ([]*websocket.Conn, []*websocket.Conn) {
	slowTarget := int(float64(total) * slowRatio)
	var healthyConns []*websocket.Conn
	var slowConns []*websocket.Conn
	var mu sync.Mutex

	var wg sync.WaitGroup
	semaphore := make(chan struct{}, 25) // max 25 concurrent handshakes to prevent OS port exhaustion

	for i := 1; i <= total; i++ {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		semaphore <- struct{}{}
		uid := fmt.Sprintf("bench-user-%d", i)
		isSlow := i <= slowTarget

		go func(uid string, isSlow bool) {
			defer wg.Done()
			defer func() { <-semaphore }()

			token, _ := ctxdata.GetJwtToken(jwtSecret, time.Now().Unix(), 86400, uid)
			header := http.Header{
				"Authorization": []string{"Bearer " + token},
				"token":         []string{token},
				"x-user-id":     []string{uid},
			}
			dialCtx, dialCancel := context.WithTimeout(ctx, 15*time.Second)
			defer dialCancel()

			conn, _, err := websocket.DefaultDialer.DialContext(dialCtx, targetWS, header)
			if err != nil {
				return
			}
			atomic.AddInt64(&report.ActiveConnections, 1)

			mu.Lock()
			if isSlow {
				slowConns = append(slowConns, conn)
			} else {
				healthyConns = append(healthyConns, conn)
			}
			mu.Unlock()
		}(uid, isSlow)
	}
	wg.Wait()
	return healthyConns, slowConns
}

func runTrafficPhase(ctx context.Context, conn *websocket.Conn, groupID string, rate int, duration time.Duration, report *BenchReport, clientSendTimes *sync.Map) {
	interval := time.Second / time.Duration(rate)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	phaseEnd := time.Now().Add(duration)
	for time.Now().Before(phaseEnd) && ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			clientMsgID := newClientMsgID()
			sendTime := time.Now()
			clientSendTimes.Store(clientMsgID, sendTime)

			chatMsg := &wsserver.Message{
				FrameType: wsserver.FrameData,
				Method:    "conversation.chat",
				Data: ws.Chat{
					ConversationId: groupID,
					ChatType:       constants.GroupChatType,
					RecvId:         groupID,
					ClientMsgId:    clientMsgID,
					SendTime:       sendTime.UnixNano(),
					Msg: ws.Msg{
						MType:   constants.TextMType,
						Content: "bench load broadcast message content payload",
					},
				},
			}
			_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
			if err := conn.WriteJSON(chatMsg); err == nil {
				atomic.AddInt64(&report.TotalSent, 1)
			}
		}
	}
}

type benchPushMsg struct {
	ConversationId string `json:"conversationId"`
	ChatType       int    `json:"chatType"`
	SendId         string `json:"sendId"`
	RecvId         string `json:"recvId"`
	SendTime       int64  `json:"sendTime"`
	Msg            struct {
		MsgId   string `json:"msgId"`
		MType   int    `json:"mType"`
		Content string `json:"content"`
		Seq     int64  `json:"seq"`
	} `json:"msg"`
}

type benchReceiptMsg struct {
	ClientMsgId    string `json:"clientMsgId"`
	ConversationId string `json:"conversationId"`
	SendId         string `json:"sendId"`
	MsgId          string `json:"msgId"`
	Seq            int64  `json:"seq"`
	Status         string `json:"status"`
}

type benchFrame struct {
	FrameType wsserver.FrameType `json:"frameType"`
	Method    string             `json:"method"`
	Data      json.RawMessage    `json:"data"`
}

func runHealthyReceiver(ctx context.Context, conn *websocket.Conn, report *BenchReport, clientSendTimes *sync.Map, shardIdx int, isSenderClient bool) {
	defer conn.Close()
	defer atomic.AddInt64(&report.ActiveConnections, -1)

	var lastSeq int64
	var lastMsgID string

	for ctx.Err() == nil {
		_, payload, err := conn.ReadMessage()
		if err != nil {
			return
		}

		var frame benchFrame
		if err := json.Unmarshal(payload, &frame); err != nil {
			continue
		}

		if frame.FrameType == wsserver.FrameErr {
			fmt.Printf("[Bench WS Err] %s\n", string(frame.Data))
			continue
		}

		now := time.Now()
		switch frame.Method {
		case "conversation.accepted":
			atomic.AddInt64(&report.TotalAccepted, 1)
			var receipt benchReceiptMsg
			if err := json.Unmarshal(frame.Data, &receipt); err == nil && receipt.ClientMsgId != "" {
				if sentAt, ok := clientSendTimes.Load(receipt.ClientMsgId); ok {
					report.AcceptedStats.Record(now.Sub(sentAt.(time.Time)))
				}
			}
		case "conversation.persisted":
			atomic.AddInt64(&report.TotalPersisted, 1)
			var receipt benchReceiptMsg
			if err := json.Unmarshal(frame.Data, &receipt); err == nil && receipt.ClientMsgId != "" {
				if sentAt, ok := clientSendTimes.Load(receipt.ClientMsgId); ok {
					report.PersistedStats.Record(now.Sub(sentAt.(time.Time)))
				}
			}
		case "push":
			atomic.AddInt64(&report.TotalDelivered, 1)
			var push benchPushMsg
			if err := json.Unmarshal(frame.Data, &push); err == nil {
				if push.Msg.MsgId != "" {
					if push.Msg.MsgId == lastMsgID {
						atomic.AddInt64(&report.DuplicatePushes, 1)
					}
					lastMsgID = push.Msg.MsgId
				}
				if push.Msg.Seq > 0 {
					if lastSeq > 0 && push.Msg.Seq <= lastSeq {
						atomic.AddInt64(&report.DisorderedPushes, 1)
					}
					lastSeq = push.Msg.Seq
				}
				if push.SendTime > 0 {
					sendTime := time.Unix(0, push.SendTime)
					report.DeliveryStats.Record(shardIdx, now.Sub(sendTime))
				}
			}
		}
	}
}

func runSlowReceiver(ctx context.Context, conn *websocket.Conn, report *BenchReport) {
	defer conn.Close()
	defer atomic.AddInt64(&report.ActiveConnections, -1)

	// Slow client reads very slowly (sleeping 2 seconds after each read) to cause server outbound queue backlog
	for ctx.Err() == nil {
		var msg wsserver.Message
		if err := conn.ReadJSON(&msg); err != nil {
			if ctx.Err() == nil {
				// Disconnected due to server backpressure closing slow connection
				atomic.AddInt64(&report.SlowDisconnected, 1)
			}
			return
		}
		time.Sleep(2 * time.Second)
	}
}

func printLiveReport(r *BenchReport) {
	accP50, accP90, accP99, _, _ := r.AcceptedStats.Quantiles()
	perP50, perP90, perP99, _, _ := r.PersistedStats.Quantiles()
	delP50, delP90, delP99, _, _ := r.DeliveryStats.Quantiles()

	fmt.Printf("[Report] Sent: %d | Accepted: %d (P99:%dms) | Persisted: %d (P99:%dms) | Delivered: %d (P99:%dms) | ActiveConns: %d | SlowDropped: %d\n",
		atomic.LoadInt64(&r.TotalSent),
		atomic.LoadInt64(&r.TotalAccepted), accP99,
		atomic.LoadInt64(&r.TotalPersisted), perP99,
		atomic.LoadInt64(&r.TotalDelivered), delP99,
		atomic.LoadInt64(&r.ActiveConnections),
		atomic.LoadInt64(&r.SlowDisconnected),
	)
	_ = accP50
	_ = accP90
	_ = perP50
	_ = perP90
	_ = delP50
	_ = delP90
}

func printFinalSummary(r *BenchReport, totalConnections int) {
	accP50, accP90, accP99, accMax, accCnt := r.AcceptedStats.Quantiles()
	perP50, perP90, perP99, perMax, perCnt := r.PersistedStats.Quantiles()
	delP50, delP90, delP99, delMax, delCnt := r.DeliveryStats.Quantiles()

	fmt.Println("\n" + stringsRepeat("=", 78))
	fmt.Println("             万人群聊高并发改造 验收结果评估报告 (ACCEPTANCE REPORT)             ")
	fmt.Println(stringsRepeat("=", 78))

	fmt.Printf("1. 消息总览:\n")
	fmt.Printf("   - 发送总数 (Sent):       %d\n", atomic.LoadInt64(&r.TotalSent))
	fmt.Printf("   - 已接收回执 (Accepted):   %d\n", atomic.LoadInt64(&r.TotalAccepted))
	fmt.Printf("   - 已落库回执 (Persisted):  %d\n", atomic.LoadInt64(&r.TotalPersisted))
	fmt.Printf("   - 扇出投递总数 (Delivered):%d\n", atomic.LoadInt64(&r.TotalDelivered))
	fmt.Printf("   - 慢连接熔断 (Slow Dropped):%d\n", atomic.LoadInt64(&r.SlowDisconnected))

	fmt.Printf("\n2. 延迟分位数 (Latency Quantiles):\n")
	fmt.Printf("   - Accepted 延迟  (目标 P99 <= 100ms):  P50=%dms | P90=%dms | P99=%dms | Max=%dms (N=%d)\n",
		accP50, accP90, accP99, accMax, accCnt)
	fmt.Printf("   - Persisted 延迟 (目标 P99 <= 500ms):  P50=%dms | P90=%dms | P99=%dms | Max=%dms (N=%d)\n",
		perP50, perP90, perP99, perMax, perCnt)
	fmt.Printf("   - Delivered 延迟 (目标 P99 <= 1000ms): P50=%dms | P90=%dms | P99=%dms | Max=%dms (N=%d)\n",
		delP50, delP90, delP99, delMax, delCnt)

	fmt.Printf("\n3. 可靠性与一致性指标:\n")
	fmt.Printf("   - 乱序消息数 (Disordered):  %d (目标 = 0)\n", atomic.LoadInt64(&r.DisorderedPushes))
	fmt.Printf("   - 重复消息数 (Duplicate):   %d (目标 = 0)\n", atomic.LoadInt64(&r.DuplicatePushes))

	fmt.Println("\n4. 验收目标达成判定:")
	hasSamples := atomic.LoadInt64(&r.TotalSent) > 0
	evalCriterion("Accepted P99 <= 100ms", hasSamples && accCnt > 0 && accP99 <= 100)
	evalCriterion("Persisted P99 <= 500ms", hasSamples && perCnt > 0 && perP99 <= 500)
	evalCriterion("Delivered P99 <= 1000ms", hasSamples && delCnt > 0 && delP99 <= 1000)
	evalCriterion("去重后重复为 0", hasSamples && atomic.LoadInt64(&r.DuplicatePushes) == 0)
	evalCriterion("消息乱序为 0", hasSamples && atomic.LoadInt64(&r.DisorderedPushes) == 0)
	fmt.Println(stringsRepeat("=", 78))
}

func evalCriterion(name string, passed bool) {
	status := "[ PASS ]"
	if !passed {
		status = "[ FAIL ]"
	}
	fmt.Printf("   %-45s %s\n", name, status)
}

func stringsRepeat(s string, count int) string {
	var res string
	for i := 0; i < count; i++ {
		res += s
	}
	return res
}

func newClientMsgID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
