package immodels

import (
	"errors"

	"github.com/zeromicro/go-zero/core/stores/mon"
)

var (
	ErrNotFound                = mon.ErrNotFound
	ErrInvalidObjectId         = errors.New("invalid objectId")
	ErrInvalidUserConversation = errors.New("invalid user conversation")
)
