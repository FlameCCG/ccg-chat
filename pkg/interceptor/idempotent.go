package interceptor

import (
	"context"
	"fmt"
	"time"

	"easy-chat/ccg-chat/pkg/xerr"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/collection"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/core/utils"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
)

type Idempotent interface {
	Identify(ctx context.Context, method string) string                             // 获取幂等标识
	IsIdempotentMethod(method string) bool                                          // 是否支持幂等操作
	TryAcquire(ctx context.Context, id string) (resp interface{}, isAcquired bool)  // 幂等性的验证
	SaveResp(ctx context.Context, id string, resp interface{}, respErr error) error // 执行之后结果的保存
}

var (
	Tkey = "ccg-chat-idempotent-task-id"      // 请求任务的唯一标识(中间件设置的)
	Dkey = "ccg-chat-idempotent-dispatch-key" // 设置rpc调度中rpc请求的唯一标识(rpc客户端调用rpc方法时设置的)
)

func ContextWithVal(ctx context.Context) context.Context {
	// 设置请求的id
	return context.WithValue(ctx, Tkey, utils.NewUuid())
}

func ContextWithCustomKey(ctx context.Context, key string) context.Context {
	if key == "" {
		return ContextWithVal(ctx)
	}
	return context.WithValue(ctx, Tkey, key)
}

// 客户端拦截器
func NewIdempotentClient(idempotent Idempotent) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		identity := idempotent.Identify(ctx, method)
		// 在rpc请求中的头部信息
		ctx = metadata.NewOutgoingContext(ctx, map[string][]string{
			Dkey: {identity},
		})
		//请求
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func NewIdempotentServer(idempotent Idempotent) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		// 获取请求的id
		identity := metadata.ValueFromIncomingContext(ctx, Dkey)
		if len(identity) == 0 || !idempotent.IsIdempotentMethod(info.FullMethod) {
			// 不进行幂等性处理
			return handler(ctx, req)
		}

		res, acquired := idempotent.TryAcquire(ctx, identity[0])

		// 如果设置成功，说明任务没有执行
		if acquired {
			resp, err = handler(ctx, req)
			_ = idempotent.SaveResp(ctx, identity[0], resp, err)
			return resp, err
		}
		// 任务已经执行完成
		if res != nil {
			return res, nil
		}
		// 可能还在执行中或超时
		return nil, errors.WithStack(xerr.New(int(codes.DeadlineExceeded),
			fmt.Sprintf("存在其他任务正在执行，请稍后重试，identity:%s", identity[0])))
	}
}

var (
	DefaultIdempotent       = new(defaultIdempotent)
	DefaultIdempotentClient = NewIdempotentClient(DefaultIdempotent)
)

type defaultIdempotent struct {
	*redis.Redis                      // 获取和设置请求的id
	*collection.Cache                 // 存储
	method            map[string]bool // 设置支持幂等操作的rpc方法
}

// rpc端创建的默认的幂等性处理器
func NewDefaultIdempotent(c redis.RedisConf) Idempotent {
	cache, err := collection.NewCache(time.Hour)
	if err != nil {
		logx.Errorf("NewCache error: %v", err)
	}
	return &defaultIdempotent{
		Redis: redis.MustNewRedis(c),
		Cache: cache,
		method: map[string]bool{
			"/social.social/GroupCreate": true,
		},
	}
}

func (d *defaultIdempotent) Identify(ctx context.Context, method string) string {
	id := ctx.Value(Tkey)
	// 生成请求id
	rpcId := fmt.Sprintf("%v.%s", id, method)
	return rpcId
}

func (d *defaultIdempotent) IsIdempotentMethod(method string) bool {
	return d.method[method]
}

func (d *defaultIdempotent) TryAcquire(ctx context.Context, id string) (resp interface{}, isAcquired bool) {
	// 基于redis实现
	res, err := d.SetnxEx(id, "1", 3600)
	if err != nil {
		return nil, false
	}
	// 设置成功
	if res {
		return nil, true
	}
	// 已经存在了
	if d.Cache != nil {
		resp, _ = d.Cache.Get(id)
	}
	return resp, false
}

func (d *defaultIdempotent) SaveResp(ctx context.Context, id string, resp interface{}, respErr error) error {
	if respErr != nil {
		// 失败时清除 Redis 幂等标记，允许客户端重试
		if d.Redis != nil {
			_, _ = d.Redis.Del(id)
		}
		if d.Cache != nil {
			d.Cache.Del(id)
		}
		return nil
	}
	if d.Cache != nil && resp != nil {
		d.Cache.SetWithExpire(id, resp, time.Hour)
	}
	return nil
}
