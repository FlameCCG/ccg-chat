package main

import (
	"flag"
	"sync"
	"time"

	"easy-chat/ccg-chat/apps/user/rpc/internal/config"
	"easy-chat/ccg-chat/apps/user/rpc/internal/server"
	"easy-chat/ccg-chat/apps/user/rpc/internal/svc"
	"easy-chat/ccg-chat/apps/user/rpc/user"
	"easy-chat/ccg-chat/pkg/configserver"
	"easy-chat/ccg-chat/pkg/constants"
	"easy-chat/ccg-chat/pkg/interceptor/rpcserver"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

var configFile = flag.String("f", "etc/dev/user.yaml", "the config file")

func main() {
	flag.Parse()

	loader := configserver.NewConfigServer(*configFile, newSailConfig())
	defer loader.Close()

	var c config.Config
	if err := loader.MustLoad(&c); err != nil {
		panic(err)
	}

	ctx := svc.NewServiceContext(c)
	if err := ctx.SetRootToken(); err != nil {
		panic(err)
	}
	stopRenewal := startRootTokenRenewal(ctx)
	defer stopRenewal()

	server := zrpc.MustNewServer(c.RpcServerConf, func(grpcServer *grpc.Server) {
		user.RegisterUserServer(grpcServer, server.NewUserServer(ctx))
		if c.Mode == service.DevMode || c.Mode == service.TestMode {
			reflection.Register(grpcServer)
		}
	})
	defer server.Stop()

	server.AddUnaryInterceptors(rpcserver.LogInterceptor)

	logx.Infof("starting user rpc server at %s", c.ListenOn)
	server.Start()
}

// newSailConfig 组装配置中心连接：本地配置文件可选的 Sail 段 +
// SAIL_ETCD_ENDPOINTS / SAIL_PROJECT_KEY 环境变量覆盖。ProjectKey 为空
// 时返回 nil，服务直接使用本地配置文件运行。
func newSailConfig() configserver.ConfigServer {
	sail := configserver.LoadBootstrap(*configFile).Sail
	sail.Namespace = "user"
	sail.Configs = "user-rpc.yaml"
	sail.ConfigFilePath = "./conf"
	sail.LogLevel = "DEBUG"
	sail.ApplyEnvOverrides()
	if sail.ProjectKey == "" {
		return nil
	}
	return configserver.NewSail(&sail)
}

// startRootTokenRenewal keeps the system token valid for task callbacks and
// returns a stop function that waits for the renewal goroutine to exit.
func startRootTokenRenewal(ctx *svc.ServiceContext) func() {
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		interval := time.Duration(constants.SYSTEM_ROOT_TOKEN_EXPIRE_SECONDS/3) * time.Second
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				if err := ctx.SetRootToken(); err != nil {
					logx.Errorf("renew system root token error: %v", err)
				}
			}
		}
	})

	return func() {
		close(done)
		wg.Wait()
	}
}
