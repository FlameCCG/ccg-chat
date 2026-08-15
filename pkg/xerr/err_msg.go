/**
 * @author: dn-jinmin/dn-jinmin
 * @doc:
 */

package xerr

var codeText = map[int]string{
	ServerCommonError:    "服务器异常，稍后再尝试",
	RequestParamError:    "请求参数有误",
	DbError:              "数据库繁忙，稍后再尝试",
	UnauthorizedError:    "未登录或登录已过期",
	ForbiddenError:       "无权执行该操作",
	NotFoundError:        "请求的资源不存在",
	ConflictError:        "资源状态冲突，请刷新后重试",
	TooManyRequestsError: "请求过于频繁，请稍后再试",
}

func ErrMsg(errCode int) string {
	if msg, ok := codeText[errCode]; ok {
		return msg
	}
	return codeText[ServerCommonError]
}
