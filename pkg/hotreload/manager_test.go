package hotreload

import (
	"errors"
	"testing"
)

func TestManagerBuildFailureKeepsOldServer(t *testing.T) {
	var manager Manager
	var oldStops int

	start1, err := manager.Restart(func() (StartFunc, StopFunc, error) {
		return func() error { return nil }, func() { oldStops++ }, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if start1 == nil {
		t.Fatal("start1 is nil")
	}

	_, err = manager.Restart(func() (StartFunc, StopFunc, error) {
		return nil, nil, errors.New("invalid config")
	})
	if err == nil {
		t.Fatal("expected build error")
	}
	if oldStops != 0 {
		t.Fatalf("invalid config stopped old server %d times", oldStops)
	}
}

func TestManagerSwapsAndStopsOldOnce(t *testing.T) {
	var manager Manager
	var oldStops, newStops int

	start1, err := manager.Restart(func() (StartFunc, StopFunc, error) {
		return func() error { return nil }, func() { oldStops++ }, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	start2, err := manager.Restart(func() (StartFunc, StopFunc, error) {
		return func() error { return nil }, func() { newStops++ }, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// The manager itself must not start/stop the returned servers.
	if oldStops != 1 || newStops != 0 {
		t.Fatalf("oldStops=%d newStops=%d, want 1/0", oldStops, newStops)
	}
	if start1 == nil || start2 == nil {
		t.Fatal("start functions must be returned")
	}
}
