package main

import (
	"flag"

	"easy-chat/ccg-chat/apps/task/mq/internal/config"
	"easy-chat/ccg-chat/apps/task/mq/internal/handler"
	"easy-chat/ccg-chat/apps/task/mq/internal/svc"

	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
)

var configFile = flag.String("f", "etc/dev/task.yaml", "the config file")

func main() {
	flag.Parse()
	var c config.Config
	conf.MustLoad(*configFile, &c)
	if err := c.SetUp(); err != nil {
		logx.Errorf("task mq config set up failed: %v", err)
		return
	}
	ctx := svc.NewServiceContext(c)
	listen := handler.NewListen(ctx)
	serviceGroup := service.NewServiceGroup()
	for _, s := range listen.Services() {
		serviceGroup.Add(s)
	}
	defer serviceGroup.Stop()
	logx.Infof("starting task mq consumer at %s", c.ListenOn)
	serviceGroup.Start()
}
