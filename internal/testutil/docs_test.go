package testutil_test

import (
	"os"
	"path/filepath"
	"testing"

	"go.uber.org/goleak"

	"github.com/flexer2006/hopper/internal/testutil"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(
		m,
		goleak.IgnoreTopFunction("github.com/flexer2006/hopper/internal/testutil_test.leakUnreachableGoroutine"),
	)
}

func TestModuleRootFindsGoMod(t *testing.T) {
	t.Parallel()

	root := testutil.ModuleRoot(t)
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("ModuleRoot() = %q: %v", root, err)
	}
}

func TestAPIFileResolvesOpenAPI(t *testing.T) {
	t.Parallel()

	path := testutil.APIFile(t, "openapi.yaml")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("APIFile(openapi.yaml) = %q: %v", path, err)
	}
}
