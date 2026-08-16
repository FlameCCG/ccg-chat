package configserver

import (
	"encoding/json"
	"os"

	"github.com/HYY-yu/sail-client"
	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/logx"
)

// 环境变量名，用于覆盖本地配置文件中的 Sail 连接信息，
// 使各环境的 ETCD 地址与 ProjectKey 不必写进仓库。
const (
	EnvETCDEndpoints = "SAIL_ETCD_ENDPOINTS"
	EnvProjectKey    = "SAIL_PROJECT_KEY"
	EnvLogLevel      = "SAIL_LOG_LEVEL"
)

type Config struct {
	ETCDEndpoints  string `toml:"etcd_endpoints" json:",optional"` // 逗号分隔的ETCD地址,如: 0.0.0.0:2379,0.0.0.0:12379,0.0.0.0:22379
	ProjectKey     string `toml:"project_key" json:",optional"`
	Namespace      string `toml:"namespace" json:",optional"`
	Configs        string `toml:"configs" json:",optional"`          // 逗号分隔的 config_name.config_type,如: mysql.toml,
	ConfigFilePath string `toml:"config_file_path" json:",optional"` // 本地配置文件存放路径,空代表不存储本地配置文件
	LogLevel       string `toml:"log_level" json:",optional"`        // 日志级别(DEBUG|INFO|WARN|ERROR),默认 WARN
}

// Bootstrap 是服务本地配置文件中可选的 Sail 段：声明了该段（或设置了
// SAIL_PROJECT_KEY 环境变量）时服务从配置中心加载配置，否则直接使用
// 本地配置文件运行。
type Bootstrap struct {
	Sail Config `json:",optional"`
}

// LoadBootstrap 从服务本地配置文件读取可选的 Sail 段。文件中没有该段时
// 返回零值，由调用方决定是否启用配置中心。
func LoadBootstrap(configFile string) *Bootstrap {
	var boot Bootstrap
	// 解析失败时交由后续的完整配置加载去报告真实错误，这里保持零值即可。
	_ = conf.Load(configFile, &boot)
	return &boot
}

// ApplyEnvOverrides 用 SAIL_* 环境变量覆盖文件中的连接信息。
func (c *Config) ApplyEnvOverrides() {
	if v := os.Getenv(EnvETCDEndpoints); v != "" {
		c.ETCDEndpoints = v
	}
	if v := os.Getenv(EnvProjectKey); v != "" {
		c.ProjectKey = v
	}
	if v := os.Getenv(EnvLogLevel); v != "" {
		c.LogLevel = v
	}
}

type Sail struct {
	*sail.Sail
	sail.OnConfigChange
	c *Config
}

func NewSail(cfg *Config) *Sail {
	//s := sail.New(&sail.MetaConfig{
	//	ETCDEndpoints:  cfg.ETCDEndpoints,
	//	ProjectKey:     cfg.ProjectKey,
	//	Namespace:      cfg.Namespace,
	//	Configs:        cfg.Configs,
	//	ConfigFilePath: cfg.ConfigFilePath,
	//	LogLevel:       cfg.LogLevel,
	//})
	return &Sail{c: cfg}
}

func (s *Sail) FromJsonBytes() ([]byte, error) {
	if err := s.Pull(); err != nil {
		return nil, err
	}
	return s.fromJsonBytes(s.Sail)
}

func (s *Sail) fromJsonBytes(sail *sail.Sail) ([]byte, error) {
	v, err := sail.MergeVipers()
	if err != nil {
		return nil, err
	}
	data := v.AllSettings()
	return json.Marshal(data)
}

func (s *Sail) Build() error {
	var opts []sail.Option
	if s.OnConfigChange != nil {
		opts = append(opts, sail.WithOnConfigChange(s.OnConfigChange))
	}
	s.Sail = sail.New(&sail.MetaConfig{
		ETCDEndpoints:  s.c.ETCDEndpoints,
		ProjectKey:     s.c.ProjectKey,
		Namespace:      s.c.Namespace,
		Configs:        s.c.Configs,
		ConfigFilePath: s.c.ConfigFilePath,
		LogLevel:       s.c.LogLevel,
	}, opts...)
	return s.Sail.Err()
}

func (s *Sail) SetOnChange(f OnChange) {
	s.OnConfigChange = func(configFileKey string, sail *sail.Sail) {
		data, err := s.fromJsonBytes(sail)
		logx.Infof("configserver: config changed, configFileKey: %s", configFileKey)
		if err != nil {
			logx.Errorf("configserver: failed to marshal config data, err: %v", err)
			return
		}
		if err = f(data); err != nil {
			logx.Errorf("configserver: failed to call OnChange, err: %v", err)
			return
		}
	}
}
func (s *Sail) Error() error {
	return s.Err()
}
