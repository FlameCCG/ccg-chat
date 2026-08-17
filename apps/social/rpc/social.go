package main

import (
	"flag"

	"easy-chat/ccg-chat/apps/social/rpc/internal/config"
	"easy-chat/ccg-chat/apps/social/rpc/internal/server"
	"easy-chat/ccg-chat/apps/social/rpc/internal/svc"
	"easy-chat/ccg-chat/apps/social/rpc/social"
	"easy-chat/ccg-chat/pkg/configserver"
	"easy-chat/ccg-chat/pkg/interceptor"
	"easy-chat/ccg-chat/pkg/interceptor/rpcserver"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

var configFile = flag.String("f", "etc/dev/social.yaml", "the config file")

func main() {
	flag.Parse()

	loader := configserver.NewConfigServer(*configFile, newSailConfig())
	defer loader.Close()

	var c config.Config
	if err := loader.MustLoad(&c); err != nil {
		panic(err)
	}

	ctx := svc.NewServiceContext(c)
	server := zrpc.MustNewServer(c.RpcServerConf, func(grpcServer *grpc.Server) {
		social.RegisterSocialServer(grpcServer, server.NewSocialServer(ctx))
		if c.Mode == service.DevMode || c.Mode == service.TestMode {
			reflection.Register(grpcServer)
		}
	})
	defer server.Stop()

	server.AddUnaryInterceptors(rpcserver.LogInterceptor, rpcserver.SyncxLimitInterceptor(10))
	server.AddUnaryInterceptors(interceptor.NewIdempotentServer(interceptor.NewDefaultIdempotent(c.Cache[0].RedisConf)))

	logx.Infof("starting social rpc server at %s", c.ListenOn)
	server.Start()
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
