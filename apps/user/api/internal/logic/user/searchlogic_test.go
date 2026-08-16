package user

import (
	"strings"
	"testing"
)

func TestQueryRoutingPattern(t *testing.T) {
	testCases := []struct {
		name    string
		query   string
		isPhone bool
		isUid   bool
		isName  bool
	}{
		{
			name:    "Standard mobile phone",
			query:   "13800138000",
			isPhone: true,
		},
		{
			name:  "Hexadecimal UID lower",
			query: "0x0000000100000001",
			isUid: true,
		},
		{
			name:  "Hexadecimal UID upper",
			query: "0X0000000100000001",
			isUid: true,
		},
		{
			name:   "User nickname",
			query:  "Alice",
			isName: true,
		},
		{
			name:   "Short number nickname",
			query:  "12345",
			isName: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			trimmed := strings.TrimSpace(tc.query)
			isPhone := phoneRegex.MatchString(trimmed)
			isUid := strings.HasPrefix(trimmed, "0x") || strings.HasPrefix(trimmed, "0X")
			isName := !isPhone && !isUid

			if isPhone != tc.isPhone {
				t.Fatalf("expected isPhone=%v, got %v", tc.isPhone, isPhone)
			}
			if isUid != tc.isUid {
				t.Fatalf("expected isUid=%v, got %v", tc.isUid, isUid)
			}
			if isName != tc.isName {
				t.Fatalf("expected isName=%v, got %v", tc.isName, isName)
			}
		})
	}
}
