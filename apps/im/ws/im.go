package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"
	"time"

	"easy-chat/ccg-chat/apps/im/ws/internal/config"
	"easy-chat/ccg-chat/apps/im/ws/internal/handler"
	"easy-chat/ccg-chat/apps/im/ws/internal/svc"
	"easy-chat/ccg-chat/apps/im/ws/websocket"
	"easy-chat/ccg-chat/pkg/configserver"
	"easy-chat/ccg-chat/pkg/online"

	"github.com/zeromicro/go-zero/core/logx"
)

var configFile = flag.String("f", "etc/dev/im.yaml", "the config file path")

// redisOpTimeout bounds every online-status Redis round-trip issued from the
// lifecycle callbacks. They run on connection hot paths and must never hang.
const redisOpTimeout = 3 * time.Second

func main() {
	flag.Parse()

	loader := configserver.NewConfigServer(*configFile, newSailConfig())
	defer loader.Close()

	var cfg config.Config
	if err := loader.MustLoad(&cfg); err != nil {
		panic(err)
	}
	if err := cfg.SetUp(); err != nil {
		logx.Errorf("set up ws config error: %v", err)
		return
	}
	ctx := svc.NewServiceContext(cfg)

	// defer 为 LIFO：先停 WS 服务器（不再产生新的 Kafka 推送），再关闭
	// Kafka 生产者，避免停机丢弃在途消息。
	defer ctx.Stop()

	// Online status lives in Redis, one key per user with its own TTL.
	// Reconnects and WS activity rewrite the key (an activity timestamp) and
	// refresh the TTL; only a clean disconnect removes it. Rewriting on
	// connect is what makes a reconnect recover its online key after the old
	// connection's disconnect hook removed it.
	markOnline := func(uid string) {
		if uid == "" {
			return
		}
		c, cancel := context.WithTimeout(context.Background(), redisOpTimeout)
		defer cancel()
		if err := online.Mark(c, ctx.Redis, uid, time.Now()); err != nil {
			logx.Infof("refresh online status failed uid: %v err: %v", uid, err)
		}
	}
	removeOnline := func(uid string) {
		if uid == "" {
			return
		}
		c, cancel := context.WithTimeout(context.Background(), redisOpTimeout)
		defer cancel()
		if err := online.Remove(c, ctx.Redis, uid); err != nil {
			logx.Infof("remove online status failed uid: %v err: %v", uid, err)
		}
	}

	opts := []websocket.ServerOptions{
		websocket.WithServerAuthentication(handler.NewJWTAuth(ctx)),
		websocket.WithServerAck(websocket.NoAck),
		websocket.WithServerMaxConnectionIdle(10 * time.Minute),
		websocket.WithServerReadWriteTimeout(10*time.Minute, 10*time.Second),
		websocket.WithServerLifecycle(markOnline, removeOnline, markOnline),
	}
	scheme := "ws"
	if cfg.Tls.CertFile != "" && cfg.Tls.KeyFile != "" {
		scheme = "wss"
		opts = append(opts, websocket.WithServerTLS(cfg.Tls.CertFile, cfg.Tls.KeyFile))
	}
	srv := websocket.NewServer(cfg.ListenOn, opts...)
	defer srv.Stop()
	handler.RegisterHandlers(srv, ctx)

	// SIGTERM/SIGINT 下优雅停机：关闭连接、触发 offline 回调。
	// 没有 signal 处理时进程被直接杀死，defer srv.Stop() 不会执行。
	go func() {
		c := make(chan os.Signal, 1)
		signal.Notify(c, syscall.SIGINT, syscall.SIGTERM)
		<-c
		logx.Info("websocket server shutting down on signal")
		srv.Stop()
	}()

	logx.Infof("starting websocket server at %s://%s", scheme, cfg.ListenOn)
	if err := srv.Start(); err != nil {
		logx.Errorf("websocket server exited: %v", err)
	}
}

// newSailConfig 组装配置中心连接：本地配置文件可选的 Sail 段 +
// SAIL_ETCD_ENDPOINTS / SAIL_PROJECT_KEY 环境变量覆盖。ProjectKey 为空
// 时返回 nil，服务直接使用本地配置文件运行。
func newSailConfig() configserver.ConfigServer {
	sail := configserver.LoadBootstrap(*configFile).Sail
	sail.Namespace = "im"
	sail.Configs = "im-ws.yaml"
	sail.ConfigFilePath = "./conf"
	sail.LogLevel = "DEBUG"
	sail.ApplyEnvOverrides()
	if sail.ProjectKey == "" {
		return nil
	}
	return configserver.NewSail(&sail)
}
