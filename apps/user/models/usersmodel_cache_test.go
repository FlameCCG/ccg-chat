package models

import (
	"fmt"
	"testing"
)

func TestPhoneAndIDCacheKeysAreIndependent(t *testing.T) {
	phoneKey := fmt.Sprintf("%s%v", cacheUsersPhonePrefix, "13800138000")
	idKey := fmt.Sprintf("%s%v", cacheUsersIdPrefix, "13800138000")
	if phoneKey == idKey {
		t.Fatalf("phone and id cache keys collide: %q", phoneKey)
	}
	if phoneKey != "cache:users:phone:13800138000" {
		t.Fatalf("unexpected phone key: %q", phoneKey)
	}
	if idKey != "cache:users:id:13800138000" {
		t.Fatalf("unexpected id key: %q", idKey)
	}
}
