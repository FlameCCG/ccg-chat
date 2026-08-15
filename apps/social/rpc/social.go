package main

import (
	"easy-chat/ccg-chat/pkg/configserver"
	"easy-chat/ccg-chat/pkg/interceptor"
	"easy-chat/ccg-chat/pkg/interceptor/rpcserver"
	"flag"
	"fmt"
	"sync"

	"easy-chat/ccg-chat/apps/social/rpc/internal/config"
	"easy-chat/ccg-chat/apps/social/rpc/internal/server"
	"easy-chat/ccg-chat/apps/social/rpc/internal/svc"
	"easy-chat/ccg-chat/apps/social/rpc/social"

	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

var wg sync.WaitGroup
var grpcSvr *grpc.Server
var configFile = flag.String("f", "etc/dev/social.yaml", "the config.go file")

func main() {
	flag.Parse()
	var c config.Config
	//conf.MustLoad(*configFile, &c)
	err := configserver.NewConfigServer(*configFile, configserver.NewSail(&configserver.Config{
		ETCDEndpoints:  "192.168.40.6:3379",
		ProjectKey:     "98c6f2c2287f4c73cea3d40ae7ec3ff2",
		Namespace:      "social",
		Configs:        "social-rpc.yaml",
		ConfigFilePath: "./conf",
		LogLevel:       "DEBUG",
	})).MustLoad(&c, func(bytes []byte) error {
		var cfg config.Config
		configserver.LoadFromJsonBytes(bytes, &cfg)
		wg.Add(1)
		grpcSvr.GracefulStop()
		go func(c config.Config) {
			defer wg.Done()
			Run(c)
		}(c)
		return nil
	})
	if err != nil {
		panic(err)
	}
	wg.Add(1)
	go func(c config.Config) {
		defer wg.Done()
		Run(c)
	}(c)
	wg.Wait()

}

func Run(c config.Config) {
	ctx := svc.NewServiceContext(c)
	s := zrpc.MustNewServer(c.RpcServerConf, func(grpcServer *grpc.Server) {
		grpcSvr = grpcServer
		social.RegisterSocialServer(grpcServer, server.NewSocialServer(ctx))
		if c.Mode == service.DevMode || c.Mode == service.TestMode {
			reflection.Register(grpcServer)
		}
	})
	s.AddUnaryInterceptors(rpcserver.LogInterceptor, rpcserver.SyncxLimitInterceptor(10))
	s.AddUnaryInterceptors(interceptor.NewIdempotentServer(interceptor.NewDefaultIdempotent(c.Cache[0].RedisConf)))
	defer s.Stop()
	fmt.Printf("Starting rpc server at %s...\n", c.ListenOn)
	s.Start()
}
