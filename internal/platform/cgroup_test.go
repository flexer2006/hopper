package platform_test

import (
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	"testing"

	"github.com/flexer2006/hopper/internal/platform"
)

func TestCalibrateMemoryLimitFrom(t *testing.T) {
	prev := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(prev) })

	t.Setenv("GOMEMLIMIT", "")

	dir := t.TempDir()

	p := filepath.Join(dir, "memory.max")
	if err := os.WriteFile(p, []byte("268435456\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := platform.CalibrateMemoryLimitFrom(p, 0)
	if err != nil {
		t.Fatalf("CalibrateMemoryLimitFrom() err = %v", err)
	}

	rawMax := float64(268435456)
	want := int64(rawMax * 0.85)
	if got != want {
		t.Fatalf("limit = %d, want %d", got, want)
	}

	unlimitedPath := filepath.Join(dir, "memory.max.unlimited")
	if writeErr := os.WriteFile(unlimitedPath, []byte("max\n"), 0o600); writeErr != nil {
		t.Fatal(writeErr)
	}

	got, err = platform.CalibrateMemoryLimitFrom(unlimitedPath, 0.85)
	if err != nil {
		t.Fatalf("CalibrateMemoryLimitFrom() err = %v", err)
	}

	if got < 0 {
		t.Fatalf("got = %d, want non-negative", got)
	}

	got, err = platform.CalibrateMemoryLimitFrom(filepath.Join(dir, "missing"), 0.85)
	if err != nil {
		t.Fatalf("CalibrateMemoryLimitFrom() err = %v", err)
	}

	if got < 0 {
		t.Fatalf("got = %d, want non-negative", got)
	}

	for _, raw := range [...]string{"not-a-number", "0", "-5"} {
		badPath := filepath.Join(dir, "bad-"+raw)
		if writeErr := os.WriteFile(badPath, []byte(raw), 0o600); writeErr != nil {
			t.Fatal(writeErr)
		}

		if _, badErr := platform.CalibrateMemoryLimitFrom(badPath, 0.85); badErr == nil {
			t.Fatalf("CalibrateMemoryLimitFrom(%q) = nil, want error", raw)
		}
	}

	if _, defErr := platform.CalibrateMemoryLimit(); defErr != nil {
		t.Fatalf("CalibrateMemoryLimit() err = %v", defErr)
	}
}

func TestCalibrateMemoryLimitRespectsExplicitEnv(t *testing.T) {
	prev := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(prev) })

	t.Setenv("GOMEMLIMIT", "100MiB")

	p := filepath.Join(t.TempDir(), "memory.max.ignored")
	if err := os.WriteFile(p, []byte("bad"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := platform.CalibrateMemoryLimitFrom(p, 0.85); err != nil {
		t.Fatalf("CalibrateMemoryLimitFrom() with GOMEMLIMIT set err = %v", err)
	}
}

func TestCalibrateMemoryLimitFromNaNRatio(t *testing.T) {
	prev := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(prev) })

	t.Setenv("GOMEMLIMIT", "")

	p := filepath.Join(t.TempDir(), "memory.max")
	if err := os.WriteFile(p, []byte("268435456\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	rawMax := float64(268435456)
	want := int64(rawMax * 0.85)
	for _, badRatio := range [...]float64{math.NaN(), 1.0, 1.5} {
		got, err := platform.CalibrateMemoryLimitFrom(p, badRatio)
		if err != nil {
			t.Fatalf("CalibrateMemoryLimitFrom(%v) err = %v", badRatio, err)
		}

		if got != want {
			t.Fatalf("CalibrateMemoryLimitFrom(%v) = %d, want %d", badRatio, got, want)
		}
	}
}
