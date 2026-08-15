package job

import (
	"context"
	"errors"
	"time"
)

var ErrJobTimeout = errors.New("job timeout")

// RetryJetLagFunc 定义重试的时间策略
type RetryJetLagFunc func(ctx context.Context, retryCount int, lastTime time.Duration) time.Duration

// RetryJetLagAlways 重试的时间策略，每次重试间隔都为 DefaultRetryJetLag
func RetryJetLagAlways(ctx context.Context, retryCount int, lastTime time.Duration) time.Duration {
	return DefaultRetryJetLag
}

// IsRetryFunc 是否进行重试
type IsRetryFunc func(ctx context.Context, retryCount int, err error) bool

func RetryAlways(ctx context.Context, retryCount int, err error) bool {
	return true
}

func WithRetry(ctx context.Context, handler func(ctx context.Context) error, opts ...RetryOptions) error {
	opt := newOptions(opts...)
	_, ok := ctx.Deadline()
	if !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, opt.timeout)
		defer cancel()
	}
	var (
		herr        error
		retryJetLag time.Duration
	)
	for i := 0; i < opt.retryNums; i++ {
		// 使用带缓冲 channel 避免 goroutine 在超时退出后永久阻塞泄漏
		ch := make(chan error, 1)
		go func() {
			ch <- handler(ctx)
		}()
		select {
		case herr = <-ch:
			if herr == nil {
				return nil
			}
			if !opt.isRetryFunc(ctx, i, herr) {
				return herr
			}
			retryJetLag = opt.retryJetLag(ctx, i, retryJetLag)
			select {
			case <-ctx.Done():
				return ErrJobTimeout
			case <-time.After(retryJetLag):
			}
		case <-ctx.Done():
			return ErrJobTimeout
		}
	}
	return herr
}
