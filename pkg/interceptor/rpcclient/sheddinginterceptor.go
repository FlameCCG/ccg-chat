package rpcclient

import (
	"context"
	"fmt"
	"github.com/zeromicro/go-zero/core/load"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"sync"
)

var (
	sheddingStat *load.SheddingStat // 用于统计负载降级的数据（如丢弃的请求数量等）
	shedder      load.Shedder       // 是负载降级器，用于判断当前是否应该拒绝新的请求
	lock         sync.Mutex         // 互斥锁，用于保护全局变量的并发安全初始化
)

//	创建一个带负载降级功能的 gRPC 客户端拦截器
//
// sname: 服务名称，用于标识统计数据
// opts: 负载降级器的配置选项
// 客户端发起 RPC 调用
// ↓
// 进入负载降级拦截器
// ↓
// [决策阶段]
// 1. 检查 CPU 使用率: 当前 CPU = 95% (< 100%)
// 2. 查询滑动窗口统计:
// - 最近 10 秒(10个桶)总请求: 1000 次
// - 成功请求: 800 次
// - 失败请求: 200 次
// - 通过率: 80%
// 3. 计算接受概率:
// 基于 Google SRE 的自适应限流算法
// 接受概率 = max(0, (requests - K×accepts) / (requests + 1))
// 其中 K 是一个常数，通常为 1.5-2
// ↓
// [结果分支]
// 情况A: 允许通过 (80% 的情况)
// ↓
// 执行实际的 RPC 调用
// ↓
// [反馈阶段]
// - 如果成功或业务错误: promise.Pass() → 桶中成功计数 +1
// - 如果超时或服务不可用: promise.Fail() → 桶中失败计数 +1
// ↓
// 更新滑动窗口统计数据
// ↓
// 影响下一次请求的决策
//
// 情况B: 拒绝请求 (20% 的情况)
// ↓
// sheddingStat.IncrementDrop() → 丢弃计数 +1
// ↓
// 直接返回错误，不调用远程服务
func NewSheddingClient(sname string, opts ...load.ShedderOption) grpc.UnaryClientInterceptor {
	// 确保负载降级器和统计对象已经初始化
	ensureShedding(sname, opts...)

	// 返回拦截器函数，这个函数会在每次 gRPC 调用前后执行
	return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker, opts ...grpc.CallOption) (err error) {

		// 定义 promise 变量，用于向负载降级器反馈请求的执行结果
		var promise load.Promise

		// 向负载降级器请求许可，判断当前负载是否允许执行新的请求
		promise, err = shedder.Allow()
		if err != nil {
			// 如果不允许（系统过载），增加丢弃请求的统计计数
			sheddingStat.IncrementDrop()
			fmt.Println("---- sheddingStat.IncrementDrop() ----")
			// 直接返回错误，不执行实际的 RPC 调用
			return
		}

		// 调试输出：成功获得许可
		fmt.Println("--- shedder.Allow() ---", err)

		// 使用 defer 确保在函数返回前向负载降级器反馈请求的执行结果
		defer func() {
			// 判断返回的错误是否是可接受的（业务错误 vs 系统错误）
			if Acceptable(err) {
				// 如果是可接受的错误（如业务逻辑错误、参数错误等），
				// 说明服务本身是健康的，告诉负载降级器请求成功通过
				fmt.Println("---- NewSheddingClient --- acceptable promise.Pass()", err)
				promise.Pass()
			} else {
				// 如果是不可接受的错误（如超时、服务不可用等），
				// 说明服务可能有问题，告诉负载降级器请求失败
				promise.Fail()
				fmt.Println("---- NewSheddingClient --- acceptable promise.Fail()")
			}
		}()

		// 执行实际的 gRPC 调用，invoker 是真正发起远程调用的函数
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// ensureShedding 确保负载降级器和统计对象已经被初始化（单例模式）
// sname: 服务名称
// opts: 负载降级器的配置选项
func ensureShedding(sname string, opts ...load.ShedderOption) {
	// 加锁，保证并发安全
	lock.Lock()

	// 如果统计对象还没有创建，则创建一个新的
	if sheddingStat == nil {
		sheddingStat = load.NewSheddingStat(sname)
	}

	// 如果负载降级器还没有创建，则创建一个自适应负载降级器
	if shedder == nil {
		shedder = load.NewAdaptiveShedder(opts...)
	}

	// 解锁
	lock.Unlock()
}

// Acceptable 判断错误是否是"可接受的"
// 可接受的错误：表示服务本身是健康的，只是业务逻辑层面的错误
// 不可接受的错误：表示服务可能存在问题，需要触发降级保护
// err: gRPC 调用返回的错误
// 返回值: true 表示可接受，false 表示不可接受
func Acceptable(err error) bool {
	// 将错误转换为 gRPC 状态码
	switch status.Code(err) {
	// 以下几种状态码被认为是"不可接受的"，表示系统层面的错误：
	case codes.DeadlineExceeded, // 超时
		codes.Internal,          // 内部错误
		codes.Unavailable,       // 服务不可用
		codes.DataLoss,          // 数据丢失
		codes.Unimplemented:     // 未实现的方法
		return false
	// 其他状态码（如 OK、InvalidArgument、NotFound 等）都是可接受的
	// 这些通常是业务逻辑错误，不影响服务健康度
	default:
		return true
	}
}
