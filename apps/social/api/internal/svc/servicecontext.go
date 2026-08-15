package svc

import (
	"easy-chat/ccg-chat/apps/im/rpc/imclient"
	"easy-chat/ccg-chat/apps/social/api/internal/config"
	"easy-chat/ccg-chat/apps/social/rpc/socialclient"
	"easy-chat/ccg-chat/apps/user/rpc/userclient"
	"easy-chat/ccg-chat/pkg/interceptor"
	"easy-chat/ccg-chat/pkg/interceptor/rpcclient"
	"easy-chat/ccg-chat/pkg/middleware"
	"time"

	"github.com/zeromicro/go-zero/core/load"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
)

var retryPolicy = `{
	"methodConfig" : [{
	"name": [{
		"service": "social.social"
	}],
	"waitForReady": true,
	"retryPolicy": {
		"maxAttempts": 5,
		"initialBackoff": "0.001s",
		"maxBackoff": "0.002s",
		"backoffMultiplier": 1.0,
		"retryableStatusCodes": ["UNKNOWN"]   
	}
  }]
}`

type ServiceContext struct {
	Config                config.Config
	IdempotenceMiddleware rest.Middleware
	LimitMiddleware       rest.Middleware
	*redis.Redis
	socialclient.Social
	userclient.User
	imclient.Im
}

func NewServiceContext(c config.Config) *ServiceContext {
	return &ServiceContext{
		Config: c,
		Social: socialclient.NewSocial(
			zrpc.MustNewClient(
				c.SocialRpc,
				zrpc.WithDialOption(grpc.WithDefaultServiceConfig(retryPolicy)),      // 重试策略配置
				zrpc.WithUnaryClientInterceptor(interceptor.DefaultIdempotentClient), // 调用rpc方法前的幂等拦截器
			)),
		// 创建一个带负载降级功能的 User RPC 客户端
		User: userclient.NewUser(
			zrpc.MustNewClient(
				c.UserRpc,
				// 为这个 RPC 客户端添加一个一元调用拦截器（Unary Client Interceptor）
				// 拦截器会在每次 RPC 调用前后执行，实现负载降级保护
				zrpc.WithUnaryClientInterceptor(
					// 创建一个自适应负载降级客户端拦截器
					rpcclient.NewSheddingClient(
						// 用于标识和区分不同服务的统计数据
						"user-rpc",
						// === 参数2: 时间窗口桶的数量 ===
						load.WithBuckets(10),
						// 作用：将统计时间窗口划分为 10 个桶（bucket）
						// 采用滑动窗口算法来统计请求的成功/失败情况
						//      - 假设总时间窗口是 10 秒，10 个桶意味着每个桶代表 1 秒
						//      - 窗口会随时间"滑动"，最老的桶数据会被新桶替换
						//      - 桶越多，统计粒度越细，但内存开销越大
						//      - 桶越少，统计粒度越粗，但更节省资源
						// 示例：
						//      时刻 0-1s: [桶1] [桶2] ... [桶10]
						//      时刻 1-2s: [桶2] [桶3] ... [桶11]  (桶1被丢弃)
						//      每个桶记录：该时间段内的总请求数、成功数、失败数等

						load.WithCpuThreshold(80),
						// 作用：设置触发自动降级的 CPU 使用率阈值为 80%
						// 原理：自适应负载降级的多重保护机制之一
						//      - 当客户端所在机器的 CPU 使用率超过这个阈值时
						//      - 降级器会更激进地拒绝新请求，保护客户端自身
						//      - 通常建议设置为 80-90，给系统留出余量
						// 降级决策公式（简化版）：
						//      是否降级 = f(CPU使用率, 请求成功率, 响应时间)
						//      当 CPU > 阈值 时，降级概率增加

						load.WithWindow(time.Millisecond*10000),
						// 作用：设置统计的总时间窗口为 10000 毫秒（10 秒）
						// 原理：自适应降级算法需要基于历史数据做决策
						//      - 统计最近 10 秒内的所有请求情况
						//      - 结合前面的 10 个桶，每个桶代表 1 秒的数据
						//      - 窗口越大，统计数据越平滑，但对突发流量响应越慢
						//      - 窗口越小，对流量变化反应越快，但可能误判
						// 计算关系：
						//      每个桶的时间 = Window / Buckets = 10000ms / 10 = 1000ms
						//
						// 降级算法的核心逻辑：
						// 1. 计算最近 10 秒的请求通过率（pass rate）
						//    通过率 = 成功请求数 / 总请求数
						// 2. 根据通过率和 CPU 使用率，动态计算当前应该接受的请求比例
						// 3. 使用概率算法决定是否接受新请求
						//    - 如果服务健康（高通过率、低CPU），接受概率接近 100%
						//    - 如果服务异常（低通过率、高CPU），接受概率大幅降低
					),
				),
			),
		),
		Im:                    imclient.NewIm(zrpc.MustNewClient(c.ImRpc)),
		Redis:                 redis.MustNewRedis(c.Redisx),
		IdempotenceMiddleware: middleware.NewIdempotenceMiddleware().Handler, // 幂等中间件
		// 限流中间件(桶的大小为100，每秒生产1个令牌)
		LimitMiddleware: middleware.NewLimitMiddleware(c.Redisx).TokenLimitHandler(1, 100),
	}
}
