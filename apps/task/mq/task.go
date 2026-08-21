package main

import (
	"flag"

	"ccg-chat/apps/task/mq/internal/config"
	"ccg-chat/apps/task/mq/internal/handler"
	"ccg-chat/apps/task/mq/internal/svc"
	"ccg-chat/pkg/configserver"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
)

var configFile = flag.String("f", "etc/dev/task.yaml", "the config file")

func main() {
	flag.Parse()

	loader := configserver.NewConfigServer(*configFile, newSailConfig())
	defer loader.Close()

	var c config.Config
	if err := loader.MustLoad(&c); err != nil {
		panic(err)
	}
	if err := c.SetUp(); err != nil {
		logx.Errorf("task mq config set up failed: %v", err)
		return
	}
	ctx, err := svc.NewServiceContext(c)
	if err != nil {
		panic(err)
	}
	defer ctx.Stop()
	listen, err := handler.NewListen(ctx)
	if err != nil {
		panic(err)
	}
	serviceGroup := service.NewServiceGroup()
	for _, s := range listen.Services() {
		serviceGroup.Add(s)
	}
	defer serviceGroup.Stop()
	logx.Infof("starting task mq consumer at %s", c.ListenOn)
	serviceGroup.Start()
}

// newSailConfig 组装配置中心连接：本地配置文件可选的 Sail 段 +
// SAIL_ETCD_ENDPOINTS / SAIL_PROJECT_KEY 环境变量覆盖。ProjectKey 为空
// 时返回 nil，服务直接使用本地配置文件运行。
func newSailConfig() configserver.ConfigServer {
	sail := configserver.LoadBootstrap(*configFile).Sail
	sail.Namespace = "task"
	sail.Configs = "task-mq.yaml"
	sail.ConfigFilePath = "./conf"
	sail.LogLevel = "DEBUG"
	sail.ApplyEnvOverrides()
	if sail.ProjectKey == "" {
		return nil
	}
	return configserver.NewSail(&sail)
}
