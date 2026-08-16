package main

import (
	"flag"
	"sync"

	"easy-chat/ccg-chat/apps/social/rpc/internal/config"
	"easy-chat/ccg-chat/apps/social/rpc/internal/server"
	"easy-chat/ccg-chat/apps/social/rpc/internal/svc"
	"easy-chat/ccg-chat/apps/social/rpc/social"
	"easy-chat/ccg-chat/pkg/configserver"
	"easy-chat/ccg-chat/pkg/hotreload"
	"easy-chat/ccg-chat/pkg/interceptor"
	"easy-chat/ccg-chat/pkg/interceptor/rpcserver"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

var (
	wg         sync.WaitGroup
	manager    hotreload.Manager
	configFile = flag.String("f", "etc/dev/social.yaml", "the config file")
)

func main() {
	flag.Parse()
	var c config.Config
	err := configserver.NewConfigServer(*configFile, newSailConfig()).MustLoad(&c, onConfigChange)
	if err != nil {
		panic(err)
	}
	start, err := manager.Restart(func() (hotreload.StartFunc, hotreload.StopFunc, error) {
		return buildServer(c)
	})
	if err := launch(start, err); err != nil {
		panic(err)
	}
	wg.Wait()
}

// newSailConfig 组装配置中心连接：本地配置文件可选的 Sail 段 +
// SAIL_ETCD_ENDPOINTS / SAIL_PROJECT_KEY 环境变量覆盖。ProjectKey 为空
// 时返回 nil，服务直接使用本地配置文件运行。
func newSailConfig() configserver.ConfigServer {
	sail := configserver.LoadBootstrap(*configFile).Sail
	sail.Namespace = "social"
	sail.Configs = "social-rpc.yaml"
	sail.ConfigFilePath = "./conf"
	sail.LogLevel = "DEBUG"
	sail.ApplyEnvOverrides()
	if sail.ProjectKey == "" {
		return nil
	}
	return configserver.NewSail(&sail)
}

func onConfigChange(bytes []byte) error {
	var cfg config.Config
	if err := configserver.LoadFromJsonBytes(bytes, &cfg); err != nil {
		return err
	}
	start, err := manager.Restart(func() (hotreload.StartFunc, hotreload.StopFunc, error) {
		return buildServer(cfg)
	})
	if err != nil {
		logx.Errorf("hot reload build failed, keeping old server: %v", err)
		return err
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := start(); err != nil {
			logx.Errorf("restarted social rpc server exited: %v", err)
		}
	}()
	return nil
}

func launch(start hotreload.StartFunc, err error) error {
	if err != nil {
		return err
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := start(); err != nil {
			logx.Errorf("social rpc server exited: %v", err)
		}
	}()
	return nil
}

func buildServer(c config.Config) (hotreload.StartFunc, hotreload.StopFunc, error) {
	ctx := svc.NewServiceContext(c)
	var grpcHolder hotreload.GRPCServer
	s, err := zrpc.NewServer(c.RpcServerConf, func(grpcServer *grpc.Server) {
		grpcHolder.Set(grpcServer)
		social.RegisterSocialServer(grpcServer, server.NewSocialServer(ctx))
		if c.Mode == service.DevMode || c.Mode == service.TestMode {
			reflection.Register(grpcServer)
		}
	})
	if err != nil {
		return nil, nil, err
	}
	s.AddUnaryInterceptors(rpcserver.LogInterceptor, rpcserver.SyncxLimitInterceptor(10))
	s.AddUnaryInterceptors(interceptor.NewIdempotentServer(interceptor.NewDefaultIdempotent(c.Cache[0].RedisConf)))

	stop := grpcHolder.GracefulStop
	start := func() error {
		logx.Infof("starting social rpc server at %s", c.ListenOn)
		s.Start()
		return nil
	}
	return start, stop, nil
}
