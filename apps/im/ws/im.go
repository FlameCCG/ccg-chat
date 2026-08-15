package main

import (
	"easy-chat/ccg-chat/apps/im/ws/internal/config"
	"easy-chat/ccg-chat/apps/im/ws/internal/handler"
	"easy-chat/ccg-chat/apps/im/ws/internal/svc"
	"easy-chat/ccg-chat/apps/im/ws/websocket"
	"flag"
	"fmt"
	"github.com/zeromicro/go-zero/core/conf"
	"log"
)

var configFile = flag.String("f", "etc/dev/im.yaml", "the config file path")

func main() {
	flag.Parse()
	var cfg config.Config
	conf.MustLoad(*configFile, &cfg)
	if err := cfg.SetUp(); err != nil {
		log.Fatal(err)
	}
	ctx := svc.NewServiceContext(cfg)
	srv := websocket.NewServer(cfg.ListenOn,
		websocket.WithServerAuthentication(handler.NewJWTAuth(ctx)),
		websocket.WithServerAck(websocket.NoAck),
		//websocket.WithServerMaxConnectionIdle(10*time.Second),
	)
	defer srv.Stop()
	handler.RegisterHandlers(srv, ctx)
	fmt.Println("start websocket server at: ", cfg.ListenOn, "...")
	srv.Start()
}
