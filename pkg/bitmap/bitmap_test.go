package bitmap

import (
	"fmt"
	"testing"
)

func TestBitmapExactSetAndIsSet(t *testing.T) {
	bm := NewBitmap(0)
	users := []string{"user_1001", "user_1002", "user_2001", "admin_999"}

	for _, u := range users {
		if bm.IsSet(u) {
			t.Errorf("expected user %s not to be set initially", u)
		}
		bm.Set(u)
		if !bm.IsSet(u) {
			t.Errorf("expected user %s to be set after calling Set", u)
		}
	}

	// Verify an unset user is not considered set (no hash collision)
	for i := 0; i < 500; i++ {
		fakeUser := fmt.Sprintf("unrelated_user_%d", i)
		if bm.IsSet(fakeUser) {
			t.Errorf("user %s should not be set (collision detected!)", fakeUser)
		}
	}

	// Export and Load roundtrip
	exported := bm.Export()
	loaded := Load(exported)

	for _, u := range users {
		if !loaded.IsSet(u) {
			t.Errorf("loaded bitmap missing user %s", u)
		}
	}
	if loaded.IsSet("unrelated_user_1") {
		t.Errorf("loaded bitmap falsely has unrelated_user_1")
	}
}

func TestIsBitmapEmpty(t *testing.T) {
	if !IsBitmapEmpty(nil) {
		t.Errorf("nil slice should be empty")
	}
	if !IsBitmapEmpty([]byte{}) {
		t.Errorf("empty slice should be empty")
	}
	if !IsBitmapEmpty([]byte("[]")) {
		t.Errorf("empty json array should be empty")
	}
	bm := NewBitmap(0)
	bm.Set("u1")
	if IsBitmapEmpty(bm.Export()) {
		t.Errorf("non-empty bitmap export should not be empty")
	}
}

func BenchmarkBitmapSet(b *testing.B) {
	bm := NewBitmap(0)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bm.Set(fmt.Sprintf("user_%d", i%1024))
	}
}

func BenchmarkBitmapIsSet(b *testing.B) {
	bm := NewBitmap(0)
	for i := 0; i < 1024; i++ {
		bm.Set(fmt.Sprintf("user_%d", i))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bm.IsSet(fmt.Sprintf("user_%d", i%1024))
	}
}
