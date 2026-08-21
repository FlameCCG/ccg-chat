package svc

import "testing"

func TestKeyedLimiterEnforcesBurstPerKey(t *testing.T) {
	t.Parallel()

	limiter := newKeyedLimiter(1, 2)
	if !limiter.Allow("a") || !limiter.Allow("a") {
		t.Fatal("initial burst was rejected")
	}
	if limiter.Allow("a") {
		t.Fatal("request beyond burst was accepted")
	}
	if !limiter.Allow("b") {
		t.Fatal("one key exhausted another key's quota")
	}
}
