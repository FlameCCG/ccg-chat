package main

import (
	"context"
	"flag"
	"time"

	"easy-chat/ccg-chat/apps/im/ws/internal/config"
	"easy-chat/ccg-chat/apps/im/ws/internal/handler"
	"easy-chat/ccg-chat/apps/im/ws/internal/svc"
	"easy-chat/ccg-chat/apps/im/ws/websocket"
	"easy-chat/ccg-chat/pkg/constants"

	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/logx"
)

var configFile = flag.String("f", "etc/dev/im.yaml", "the config file path")

func main() {
	flag.Parse()
	var cfg config.Config
	conf.MustLoad(*configFile, &cfg)
	if err := cfg.SetUp(); err != nil {
		logx.Errorf("set up ws config error: %v", err)
		return
	}
	ctx := svc.NewServiceContext(cfg)

	// Online status lives in Redis with a TTL. WS activity refreshes it and
	// disconnects remove it; login only creates the initial entry.
	online := func(uid string) {
		if uid == "" {
			return
		}
		if err := ctx.Redis.ExpireCtx(context.Background(), constants.REDIS_ONLINE_USER, constants.REDIS_ONLINE_USER_TTL_SECONDS); err != nil {
			logx.Infof("refresh online status failed uid: %v err: %v", uid, err)
		}
	}
	offline := func(uid string) {
		if uid == "" {
			return
		}
		if _, err := ctx.Redis.HdelCtx(context.Background(), constants.REDIS_ONLINE_USER, uid); err != nil {
			logx.Infof("remove online status failed uid: %v err: %v", uid, err)
		}
	}

	srv := websocket.NewServer(cfg.ListenOn,
		websocket.WithServerAuthentication(handler.NewJWTAuth(ctx)),
		websocket.WithServerAck(websocket.NoAck),
		websocket.WithServerMaxConnectionIdle(10*time.Minute),
		websocket.WithServerReadWriteTimeout(10*time.Minute, 10*time.Second),
		websocket.WithServerLifecycle(online, offline, online),
	)
	defer srv.Stop()
	handler.RegisterHandlers(srv, ctx)
	logx.Infof("starting websocket server at %s", cfg.ListenOn)
	if err := srv.Start(); err != nil {
		logx.Errorf("websocket server exited: %v", err)
	}
}
