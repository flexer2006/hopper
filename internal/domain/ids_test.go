package domain_test

import (
	"errors"
	"testing"
	"time"

	"github.com/flexer2006/hopper/internal/domain"
)

func TestValidHexAndJobID(t *testing.T) {
	t.Parallel()

	if !domain.ValidJobID("0123456789abcdef01234567") {
		t.Fatal("ValidJobID(valid) = false")
	}

	if !domain.ValidHex("0123456789abcdef", 16) {
		t.Fatal("ValidHex(0..f) = false")
	}

	for _, tc := range [...]struct {
		val string
		n   int
	}{
		{val: "aa", n: -1},
		{val: "aa", n: 4},
	} {
		if domain.ValidHex(tc.val, tc.n) {
			t.Fatalf("ValidHex(%q, %d) = true", tc.val, tc.n)
		}
	}

	for b := range 256 {
		want := (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f')
		if got := domain.ValidHex(string([]byte{byte(b)}), 1); got != want {
			t.Fatalf("ValidHex(0x%02x, 1) = %v, want %v", b, got, want)
		}
	}

	for _, id := range [...]string{"aa", "0123456789abcdef0123456A"} {
		if domain.ValidJobID(id) {
			t.Fatalf("ValidJobID(%q) = true", id)
		}
	}
}

func TestTruncateRunes(t *testing.T) {
	t.Parallel()

	for _, tc := range [...]struct {
		in   string
		want string
		n    int
	}{
		{in: "abc", n: 0, want: ""},
		{in: "abc", n: -2, want: ""},
		{in: "abc", n: 5, want: "abc"},
		{in: "éééé", n: 4, want: "éééé"},
		{in: "éééééé", n: 4, want: "éééé"},
	} {
		if got := domain.TruncateRunes(tc.in, tc.n); got != tc.want {
			t.Fatalf("TruncateRunes(%q, %d) = %q, want %q", tc.in, tc.n, got, tc.want)
		}
	}
}

func TestCheckLeaseBudget(t *testing.T) {
	t.Parallel()

	if err := domain.CheckLeaseBudget(25*time.Second, 10*time.Second, 5*time.Second, 5*time.Second); err != nil {
		t.Fatalf("exact budget err = %v", err)
	}

	err := domain.CheckLeaseBudget(24*time.Second, 10*time.Second, 5*time.Second, 5*time.Second)
	if !errors.Is(err, domain.ErrLeaseBudget) {
		t.Fatalf("short lease err = %v, want ErrLeaseBudget", err)
	}
}
