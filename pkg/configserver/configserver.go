package configserver

import (
	"errors"

	"github.com/zeromicro/go-zero/core/conf"
)

var ErrNotSetConfig = errors.New("config not set")

type ConfigServer interface {
	Build() error
	Close() error
	FromJsonBytes() ([]byte, error)
	//Error() error
}

type configServer struct {
	ConfigServer
	configFile string
}

func NewConfigServer(configFile string, cs ConfigServer) *configServer {
	return &configServer{
		ConfigServer: cs,
		configFile:   configFile,
	}
}

func (c *configServer) Close() error {
	if c.ConfigServer == nil {
		return nil
	}
	return c.ConfigServer.Close()
}

// MustLoad loads one validated configuration snapshot during process startup.
// Runtime infrastructure changes are applied by restarting instances through
// the deployment layer, allowing go-zero to drain each old process normally.
func (c *configServer) MustLoad(v any) error {
	//if c.ConfigServer.Error() != nil {
	//	return c.ConfigServer.Error()
	//}
	if c.configFile == "" && c.ConfigServer == nil {
		return ErrNotSetConfig
	}
	if c.ConfigServer == nil {
		// 使用go-zero默认
		conf.MustLoad(c.configFile, v)
		return nil
	}
	if err := c.ConfigServer.Build(); err != nil {
		return err
	}

	data, err := c.ConfigServer.FromJsonBytes()
	if err != nil {
		return err
	}
	return LoadFromJsonBytes(data, v)
}

func LoadFromJsonBytes(data []byte, v any) error {
	return conf.LoadFromJsonBytes(data, v)
}

//func (c *configServer) Error() error {
//	return c.ConfigServer.Error()
//}
