package wuid

import (
	"sync"
	"testing"
)

func TestCombineIdAndSplitId(t *testing.T) {
	tests := []struct {
		a    string
		b    string
		want string
	}{
		{"0x100", "0x200", "0x100_0x200"},
		{"0x200", "0x100", "0x100_0x200"},
		{"userA", "userB", "userA_userB"},
		{"userB", "userA", "userA_userB"},
		{"10", "2", "2_10"},
	}

	for _, tt := range tests {
		got := CombineId(tt.a, tt.b)
		if got != tt.want {
			t.Errorf("CombineId(%s, %s) = %s, want %s", tt.a, tt.b, got, tt.want)
		}
		p1, p2, err := SplitId(got)
		if err != nil {
			t.Errorf("SplitId(%s) failed: %v", got, err)
		}
		if p1 == "" || p2 == "" {
			t.Errorf("SplitId(%s) returned empty parts: %s, %s", got, p1, p2)
		}
	}
}

func resetForTest() {
	mu.Lock()
	defer mu.Unlock()
	w = nil
	initialized = false
	initErr = nil
	initDSN = ""
}

func TestGenUidFailsClosedWhenInitFails(t *testing.T) {
	resetForTest()
	uid, err := GenUid("invalid-dsn-without-mysql-driver-format")
	if err == nil {
		t.Fatalf("GenUid() = %q, want initialization error", uid)
	}
	if uid != "" {
		t.Fatalf("GenUid returned uid %q alongside error", uid)
	}
	// The failed initialization is remembered so callers fail fast.
	if _, err := GenUid("invalid-dsn-without-mysql-driver-format"); err == nil {
		t.Fatal("second GenUid call succeeded after failed init")
	}
}

func TestGenUidConcurrentInitIsRaceFree(t *testing.T) {
	resetForTest()
	const workers = 32
	var wg sync.WaitGroup
	results := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			uid, err := GenUid("invalid-dsn-without-mysql-driver-format")
			if err == nil {
				results <- nil
				return
			}
			if uid != "" {
				t.Errorf("uid should be empty on error, got %q", uid)
			}
			results <- err
		}()
	}
	wg.Wait()
	close(results)
	for err := range results {
		if err == nil {
			t.Fatal("concurrent GenUid succeeded without initialized generator")
		}
	}
}
