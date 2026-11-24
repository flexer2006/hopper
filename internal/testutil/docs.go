package testutil

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func ModuleRoot(tb testing.TB) string {
	tb.Helper()

	_, file, _, ok := runtime.Caller(0)
	if !ok {
		tb.Fatal("runtime.Caller")
	}

	dir := filepath.Dir(file)
	for range 12 {
		_, err := os.Stat(filepath.Join(dir, "go.mod"))
		if err == nil {
			return dir
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}

		dir = parent
	}

	tb.Fatal("go.mod not found")

	return ""
}

func APIFile(tb testing.TB, parts ...string) string {
	tb.Helper()

	return filepath.Join(append([]string{ModuleRoot(tb), "api"}, parts...)...)
}
