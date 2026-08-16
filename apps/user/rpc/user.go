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
	"easy-chat/ccg-chat/pkg/hotreload"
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
	configFile = flag.String("f", "etc/dev/user.yaml", "the config file")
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

func onConfigChange(bytes []byte) error {
	var cfg config.Config
	if err := configserver.LoadFromJsonBytes(bytes, &cfg); err != nil {
		return err
	}
	// Build/validate the new instance first; only then stop the old one.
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
			logx.Errorf("restarted user rpc server exited: %v", err)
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
			logx.Errorf("user rpc server exited: %v", err)
		}
	}()
	return nil
}

func buildServer(c config.Config) (hotreload.StartFunc, hotreload.StopFunc, error) {
	ctx := svc.NewServiceContext(c)
	if err := ctx.SetRootToken(); err != nil {
		return nil, nil, err
	}
	// 周期性重铸系统令牌：一次性铸造 + 长有效期的旧方案在令牌过期后会让
	// task 的推送静默失败。重铸周期取有效期的 1/3，随服务的启停联动。
	renewDone := make(chan struct{})
	go func() {
		interval := time.Duration(constants.SYSTEM_ROOT_TOKEN_EXPIRE_SECONDS/3) * time.Second
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-renewDone:
				return
			case <-ticker.C:
				if err := ctx.SetRootToken(); err != nil {
					logx.Errorf("renew system root token error: %v", err)
				}
			}
		}
	}()
	var grpcHolder hotreload.GRPCServer
	s, err := zrpc.NewServer(c.RpcServerConf, func(grpcServer *grpc.Server) {
		grpcHolder.Set(grpcServer)
		user.RegisterUserServer(grpcServer, server.NewUserServer(ctx))
		if c.Mode == service.DevMode || c.Mode == service.TestMode {
			reflection.Register(grpcServer)
		}
	})
	if err != nil {
		close(renewDone)
		return nil, nil, err
	}
	s.AddUnaryInterceptors(rpcserver.LogInterceptor)

	stop := func() {
		close(renewDone)
		grpcHolder.GracefulStop()
	}
	start := func() error {
		logx.Infof("starting user rpc server at %s", c.ListenOn)
		s.Start()
		return nil
	}
	return start, stop, nil
}
