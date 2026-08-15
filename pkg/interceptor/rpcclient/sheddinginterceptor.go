package rpcclient

import (
	"context"
	"sync"

	"github.com/zeromicro/go-zero/core/load"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	sheddingMap  = make(map[string]load.Shedder)
	statMap      = make(map[string]*load.SheddingStat)
	sheddingLock sync.Mutex
)

func NewSheddingClient(sname string, opts ...load.ShedderOption) grpc.UnaryClientInterceptor {
	shedderInstance, statInstance := getOrCreateShedder(sname, opts...)

	return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker, opts ...grpc.CallOption) (err error) {

		var promise load.Promise
		promise, err = shedderInstance.Allow()
		if err != nil {
			statInstance.IncrementDrop()
			return err
		}

		defer func() {
			if Acceptable(err) {
				promise.Pass()
			} else {
				promise.Fail()
			}
		}()

		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func getOrCreateShedder(sname string, opts ...load.ShedderOption) (load.Shedder, *load.SheddingStat) {
	sheddingLock.Lock()
	defer sheddingLock.Unlock()

	stat, ok := statMap[sname]
	if !ok {
		stat = load.NewSheddingStat(sname)
		statMap[sname] = stat
	}

	shed, ok := sheddingMap[sname]
	if !ok {
		shed = load.NewAdaptiveShedder(opts...)
		sheddingMap[sname] = shed
	}

	return shed, stat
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
		codes.Internal,      // 内部错误
		codes.Unavailable,   // 服务不可用
		codes.DataLoss,      // 数据丢失
		codes.Unimplemented: // 未实现的方法
		return false
	// 其他状态码（如 OK、InvalidArgument、NotFound 等）都是可接受的
	// 这些通常是业务逻辑错误，不影响服务健康度
	default:
		return true
	}
}
