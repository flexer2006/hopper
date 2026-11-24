package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/flexer2006/hopper/internal/testutil"
)

func TestMain(m *testing.M) { testutil.VerifyTestMain(m) }

func TestRunModes(t *testing.T) {
	for _, helpArg := range [...]string{"-h", "--help", "help"} {
		if err := run([]string{helpArg}); err != nil {
			t.Fatalf("run(%q) = %v, want nil", helpArg, err)
		}
	}

	for _, bad := range [...][]string{
		nil,
		{"unknown"},
		{"api", "--extra"},
		{"health"},
		{"health", "unknown"},
		{"health", "api", "extra"},
	} {
		if err := run(bad); !errors.Is(err, errInvalidMode) {
			t.Fatalf("run(%v) = %v, want errInvalidMode", bad, err)
		}
	}

	t.Setenv("HOPPER_CONFIG_FILE", "")

	for _, mode := range [...][]string{{"api"}, {"worker"}, {"health", "api"}, {"health", "worker"}} {
		if err := run(mode); err == nil {
			t.Fatalf("run(%v) = nil, want error", mode)
		}
	}
}

func TestDeployEntrypointATDEPLOY01(t *testing.T) {
	t.Parallel()

	dockerfilePath := filepath.Join(testutil.ModuleRoot(t), "deploy", "go.Dockerfile")

	raw, err := os.ReadFile(dockerfilePath)
	if err != nil {
		t.Fatal(err)
	}

	text := string(raw)
	for _, want := range [...]string{
		"./cmd/hopper",
		`ENTRYPOINT ["/hopper"]`,
		`CMD ["api"]`,
		"USER 65532:65532",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("deploy/go.Dockerfile missing %q (AT-DEPLOY-01)", want)
		}
	}
}
