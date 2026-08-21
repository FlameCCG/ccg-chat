package kafkax

import (
	"net"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)

var netDialer = &net.Dialer{
	Timeout:   10 * time.Second,
	KeepAlive: 30 * time.Second,
	Control: func(network, address string, c syscall.RawConn) error {
		return c.Control(func(fd uintptr) {
			_ = syscall.SetsockoptInt(syscall.Handle(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
		})
	},
}

// NewTransport creates a dedicated transport with SO_REUSEADDR connection pooling.
func NewTransport() *kafka.Transport {
	return &kafka.Transport{
		Dial:        netDialer.DialContext,
		IdleTimeout: 60 * time.Second,
		MetadataTTL: 5 * time.Minute,
	}
}

// NewDialer creates a dialer with SO_REUSEADDR support for consumer groups and readers.
func NewDialer() *kafka.Dialer {
	return &kafka.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
		DualStack: true,
		DialFunc:  netDialer.DialContext,
	}
}
