package main

import (
	"flag"

	"easy-chat/ccg-chat/apps/social/api/internal/config"
	"easy-chat/ccg-chat/apps/social/api/internal/handler"
	"easy-chat/ccg-chat/apps/social/api/internal/svc"
	"easy-chat/ccg-chat/pkg/configserver"
	"easy-chat/ccg-chat/pkg/resultx"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/httpx"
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

	server := rest.MustNewServer(c.RestConf)
	defer server.Stop()

	ctx := svc.NewServiceContext(c)
	handler.RegisterHandlers(server, ctx)
	httpx.SetErrorHandlerCtx(resultx.ErrHandler(c.Name))
	httpx.SetOkHandler(resultx.OkHandler)

	logx.Infof("starting social api server at %s:%d", c.Host, c.Port)
	server.Start()
}

// newSailConfig 组装配置中心连接：本地配置文件可选的 Sail 段 +
// SAIL_ETCD_ENDPOINTS / SAIL_PROJECT_KEY 环境变量覆盖。ProjectKey 为空
// 时返回 nil，服务直接使用本地配置文件运行。
func newSailConfig() configserver.ConfigServer {
	sail := configserver.LoadBootstrap(*configFile).Sail
	sail.Namespace = "social"
	sail.Configs = "social-api.yaml"
	sail.ConfigFilePath = "./conf"
	sail.LogLevel = "DEBUG"
	sail.ApplyEnvOverrides()
	if sail.ProjectKey == "" {
		return nil
	}
	return configserver.NewSail(&sail)
}
