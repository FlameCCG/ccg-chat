package middleware

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"easy-chat/ccg-chat/pkg/ctxdata"
)

func TestBucketKeySeparatesUsersAndRoutes(t *testing.T) {
	userA := httptest.NewRequest(http.MethodPost, "/v1/social/group", nil)
	userA = userA.WithContext(context.WithValue(userA.Context(), ctxdata.Identify, "userA"))
	userB := httptest.NewRequest(http.MethodPost, "/v1/social/group", nil)
	userB = userB.WithContext(context.WithValue(userB.Context(), ctxdata.Identify, "userB"))
	otherRoute := httptest.NewRequest(http.MethodGet, "/v1/social/friends", nil)
	otherRoute = otherRoute.WithContext(context.WithValue(otherRoute.Context(), ctxdata.Identify, "userA"))

	keyA1 := bucketKey(userA)
	keyA2 := bucketKey(userA)
	keyB := bucketKey(userB)
	keyOther := bucketKey(otherRoute)

	if keyA1 != keyA2 {
		t.Fatalf("same user/route keys differ: %q != %q", keyA1, keyA2)
	}
	if keyA1 == keyB {
		t.Fatalf("different users share bucket %q", keyA1)
	}
	if keyA1 == keyOther {
		t.Fatalf("different routes share bucket %q", keyA1)
	}
}

func TestBucketKeyFallsBackToPeerIP(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/v1/social/group", nil)
	r.RemoteAddr = "203.0.113.7:5566"
	got := bucketKey(r)
	want := "POST|/v1/social/group|203.0.113.7"
	if got != want {
		t.Fatalf("bucketKey() = %q, want %q", got, want)
	}
}

func TestClientIPIgnoresPort(t *testing.T) {
	if got := clientIP("127.0.0.1:8080"); got != "127.0.0.1" {
		t.Fatalf("clientIP() = %q", got)
	}
	if got := clientIP("no-port"); got != "no-port" {
		t.Fatalf("clientIP() = %q", got)
	}
}
