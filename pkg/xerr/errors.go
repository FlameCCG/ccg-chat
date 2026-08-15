package xerr

import (
	"errors"

	xerrors "github.com/zeromicro/x/errors"
)

func New(code int, msg string) error {
	return xerrors.New(code, msg)
}

func NewMsg(msg string) error {
	return xerrors.New(ServerCommonError, msg)
}

func NewDBErr() error {
	return xerrors.New(DbError, ErrMsg(DbError))
}

func NewInternalErr() error {
	return xerrors.New(ServerCommonError, ErrMsg(ServerCommonError))
}

func NewParamErr(msg string) error {
	if msg == "" {
		msg = ErrMsg(RequestParamError)
	}
	return xerrors.New(RequestParamError, msg)
}

func NewUnauthorizedErr(msg string) error {
	if msg == "" {
		msg = ErrMsg(UnauthorizedError)
	}
	return xerrors.New(UnauthorizedError, msg)
}

func NewForbiddenErr(msg string) error {
	if msg == "" {
		msg = ErrMsg(ForbiddenError)
	}
	return xerrors.New(ForbiddenError, msg)
}

func NewNotFoundErr(msg string) error {
	if msg == "" {
		msg = ErrMsg(NotFoundError)
	}
	return xerrors.New(NotFoundError, msg)
}

func NewConflictErr(msg string) error {
	if msg == "" {
		msg = ErrMsg(ConflictError)
	}
	return xerrors.New(ConflictError, msg)
}

func NewTooManyRequestsErr(msg string) error {
	if msg == "" {
		msg = ErrMsg(TooManyRequestsError)
	}
	return xerrors.New(TooManyRequestsError, msg)
}

// CodeFromError returns the stable business code embedded in the error, or
// ServerCommonError for unknown errors.
func CodeFromError(err error) int {
	if err == nil {
		return 0
	}
	var codeMsg *xerrors.CodeMsg
	if errors.As(err, &codeMsg) && codeMsg != nil {
		return codeMsg.Code
	}
	return ServerCommonError
}
