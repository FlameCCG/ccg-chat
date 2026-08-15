package job

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWithRetry(t *testing.T) {
	var (
		ErrTest = errors.New("测试异常")
		handler = func(ctx context.Context) error {
			t.Log("执行handler")
			return ErrTest
		}
		successHandler = func(ctx context.Context) error {
			t.Log("执行 successHandler")
			return nil
		}
	)
	type args struct {
		ctx     context.Context
		handler func(context.Context) error
		opts    []RetryOptions
	}
	tests := []struct {
		name    string
		args    args
		wantErr error
	}{
		{
			"1_timeout", args{
				ctx:     context.Background(),
				handler: handler,
				opts: []RetryOptions{
					WithRetryTimeout(50 * time.Millisecond),
					WithRetryJetLagFunc(func(ctx context.Context, retryCount int, lastTime time.Duration) time.Duration {
						return 20 * time.Millisecond
					}),
				},
			}, ErrJobTimeout,
		},
		{
			"2_exhaust_retries", args{
				ctx:     context.Background(),
				handler: handler,
				opts: []RetryOptions{
					WithRetryNums(2),
					WithRetryTimeout(3 * time.Second),
					WithRetryJetLagFunc(func(ctx context.Context, retryCount int,
						lastTime time.Duration) time.Duration {
						return 10 * time.Millisecond
					}),
				},
			}, ErrTest,
		},
		{
			"3_no_retry", args{
				ctx:     context.Background(),
				handler: handler,
				opts: []RetryOptions{
					WithIsRetryFunc(func(ctx context.Context, retryCount int, err error) bool {
						return false
					}),
				},
			}, ErrTest,
		},
		{
			"4_success", args{
				ctx:     context.Background(),
				handler: successHandler,
				opts:    []RetryOptions{},
			}, nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := WithRetry(tt.args.ctx, tt.args.handler, tt.args.opts...); err != tt.wantErr {
				t.Errorf("WithRetry() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
