package main

import (
	"flag"
	"sync"

	"easy-chat/ccg-chat/apps/social/api/internal/config"
	"easy-chat/ccg-chat/apps/social/api/internal/handler"
	"easy-chat/ccg-chat/apps/social/api/internal/svc"
	"easy-chat/ccg-chat/pkg/configserver"
	"easy-chat/ccg-chat/pkg/hotreload"
	"easy-chat/ccg-chat/pkg/resultx"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/httpx"
)

var (
	wg         sync.WaitGroup
	manager    hotreload.Manager
	configFile = flag.String("f", "etc/dev/social.yaml", "the config file")
)

func main() {
	flag.Parse()
	var c config.Config
	err := configserver.NewConfigServer(*configFile, configserver.NewSail(&configserver.Config{
		ETCDEndpoints:  "192.168.40.6:3379",
		ProjectKey:     "98c6f2c2287f4c73cea3d40ae7ec3ff2",
		Namespace:      "social",
		Configs:        "social-api.yaml",
		ConfigFilePath: "./conf",
		LogLevel:       "DEBUG",
	})).MustLoad(&c, onConfigChange)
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
			logx.Errorf("restarted social api server exited: %v", err)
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
			logx.Errorf("social api server exited: %v", err)
		}
	}()
	return nil
}

func buildServer(c config.Config) (hotreload.StartFunc, hotreload.StopFunc, error) {
	server, err := rest.NewServer(c.RestConf)
	if err != nil {
		return nil, nil, err
	}
	ctx := svc.NewServiceContext(c)
	handler.RegisterHandlers(server, ctx)
	httpx.SetErrorHandlerCtx(resultx.ErrHandler(c.Name))
	httpx.SetOkHandler(resultx.OkHandler)

	stop := server.Stop
	start := func() error {
		logx.Infof("starting social api server at %s:%d", c.Host, c.Port)
		server.Start()
		return nil
	}
	return start, stop, nil
}
