package domain_test

import (
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/flexer2006/hopper/internal/domain"
)

func TestValidHexAndJobID(t *testing.T) {
	t.Parallel()

	validID := strings.Repeat("a", domain.JobIDHexLen)
	if !domain.ValidJobID(validID) {
		t.Fatalf("ValidJobID(%q) = false", validID)
	}

	if !domain.ValidHex("0123456789abcdef", 16) {
		t.Fatal("ValidHex(0..f) = false")
	}

	invalid := [...]struct {
		name string
		val  string
		n    int
	}{
		{name: "negative length", val: "aa", n: -1},
		{name: "wrong length", val: "aa", n: 4},
		{name: "uppercase", val: strings.Repeat("A", domain.JobIDHexLen), n: domain.JobIDHexLen},
		{name: "below zero", val: strings.Repeat("/", domain.JobIDHexLen), n: domain.JobIDHexLen},
		{name: "above nine", val: strings.Repeat(":", domain.JobIDHexLen), n: domain.JobIDHexLen},
		{name: "above f", val: strings.Repeat("g", domain.JobIDHexLen), n: domain.JobIDHexLen},
	}

	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if domain.ValidHex(tc.val, tc.n) {
				t.Fatalf("ValidHex(%q, %d) = true", tc.val, tc.n)
			}

			if tc.n == domain.JobIDHexLen && domain.ValidJobID(tc.val) {
				t.Fatalf("ValidJobID(%q) = true", tc.val)
			}
		})
	}
}

func TestTruncateRunes(t *testing.T) {
	t.Parallel()

	if got := domain.TruncateRunes("abc", 0); got != "" {
		t.Fatalf("TruncateRunes(0) = %q", got)
	}

	if got := domain.TruncateRunes("abc", -2); got != "" {
		t.Fatalf("TruncateRunes(-2) = %q", got)
	}

	if got := domain.TruncateRunes("abc", 5); got != "abc" {
		t.Fatalf("TruncateRunes(short) = %q", got)
	}

	exact := strings.Repeat("é", 4)
	if got := domain.TruncateRunes(exact, 4); got != exact {
		t.Fatalf("TruncateRunes(exact utf8) = %q", got)
	}

	over := strings.Repeat("é", 6)
	got := domain.TruncateRunes(over, 4)
	if utf8.RuneCountInString(got) != 4 {
		t.Fatalf("TruncateRunes(over) runes = %d, want 4", utf8.RuneCountInString(got))
	}
}

func TestCheckLeaseBudget(t *testing.T) {
	t.Parallel()

	err := domain.CheckLeaseBudget(25*time.Second, 10*time.Second, 5*time.Second, 5*time.Second)
	if err != nil {
		t.Fatalf("exact budget err = %v", err)
	}

	err = domain.CheckLeaseBudget(24*time.Second, 10*time.Second, 5*time.Second, 5*time.Second)
	if !errors.Is(err, domain.ErrLeaseBudget) {
		t.Fatalf("short lease err = %v, want ErrLeaseBudget", err)
	}
}
