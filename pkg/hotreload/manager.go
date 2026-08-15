// Package hotreload owns a single running server instance. A new instance is
// built and validated before the old one is stopped, so an invalid config
// leaves the current service untouched.
package hotreload

import (
	"fmt"
	"sync"
)

type (
	// StartFunc starts the server and blocks until it stops.
	StartFunc func() error
	// StopFunc stops one server instance and is idempotent.
	StopFunc func()
)

type Manager struct {
	mu      sync.Mutex
	current StopFunc
}

// Restart builds the next server, swaps it in, then stops the previous one.
// The returned start function belongs to the caller: run it in a goroutine or
// synchronously as appropriate for the main service loop.
func (m *Manager) Restart(build func() (StartFunc, StopFunc, error)) (StartFunc, error) {
	m.mu.Lock()
	start, stop, err := build()
	if err != nil {
		m.mu.Unlock()
		return nil, fmt.Errorf("build new server: %w", err)
	}
	old := m.current
	m.current = idempotentStop(stop)
	m.mu.Unlock()

	if old != nil {
		old()
	}
	return start, nil
}

func idempotentStop(stop StopFunc) StopFunc {
	var once sync.Once
	return func() {
		if stop != nil {
			once.Do(stop)
		}
	}
}
