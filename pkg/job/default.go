package job

import "time"

const (
	DefaultRetryJetLag  = time.Second // 间隔时间
	DefaultRetryCount   = time.Second
	DefaultRetryNums    = 5               // 重试次数
	DefaultRetryTimeout = time.Minute * 1 // 超时时间
)
