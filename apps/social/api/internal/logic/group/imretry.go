package group

import (
	"time"

	"github.com/zeromicro/go-zero/core/logx"
)

// imCallAttempts 跨服务调用 im rpc 的最大尝试次数（含首次）。
// 社交侧数据（MySQL）已提交后，im 侧（Mongo）失败只能靠有限重试 +
// 回滚补偿收敛，重试把瞬时故障引起的不一致窗口压到最小。
const imCallAttempts = 3

// withImRetry 对幂等的 im rpc 调用做有限重试（100ms、200ms 退避）。
// 调用必须幂等：会话建立为 upsert，群会话创建已存在即成功。
func withImRetry(log logx.Logger, op string, fn func() error) error {
	var err error
	for attempt := 0; attempt < imCallAttempts; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Millisecond * 100 << (attempt - 1))
		}
		if err = fn(); err == nil {
			return nil
		}
		log.Errorf("%s retry attempt: %v err: %v", op, attempt+1, err)
	}
	return err
}
