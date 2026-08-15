package job

import "time"

type (
	RetryOptions func(*retryOptions)

	retryOptions struct {
		timeout     time.Duration
		retryNums   int
		isRetryFunc IsRetryFunc
		retryJetLag RetryJetLagFunc
	}
)

func newOptions(opts ...RetryOptions) *retryOptions {
	opt := &retryOptions{
		timeout:     DefaultRetryTimeout,
		retryNums:   DefaultRetryNums,
		isRetryFunc: RetryAlways,
		retryJetLag: RetryJetLagAlways,
	}
	for _, o := range opts {
		o(opt)
	}
	return opt
}

// WithRetryTimeout 设置重试超时时间
func WithRetryTimeout(timeout time.Duration) RetryOptions {
	return func(opt *retryOptions) {
		opt.timeout = timeout
	}
}

// WithRetryNums 设置重试次数
func WithRetryNums(nums int) RetryOptions {
	return func(opt *retryOptions) {
		opt.retryNums = 1
		if nums > 1 {
			opt.retryNums = nums
		}
	}
}

// WithIsRetryFunc 设置重试的条件
func WithIsRetryFunc(f IsRetryFunc) RetryOptions {
	return func(opt *retryOptions) {
		if f != nil {
			opt.isRetryFunc = f
		}
	}
}

// WithRetryJetLagFunc 设置重试的间隔时间
func WithRetryJetLagFunc(f RetryJetLagFunc) RetryOptions {
	return func(opt *retryOptions) {
		if f != nil {
			opt.retryJetLag = f
		}
	}
}
