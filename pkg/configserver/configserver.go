package configserver

import (
	"errors"

	"github.com/zeromicro/go-zero/core/conf"
)

var ErrNotSetConfig = errors.New("config not set")

type OnChange func([]byte) error
type ConfigServer interface {
	Build() error
	SetOnChange(OnChange)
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

func (c *configServer) MustLoad(v any, change OnChange) error {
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
	if change != nil {
		c.ConfigServer.SetOnChange(change)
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
