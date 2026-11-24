//go:build integration

package integration_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/flexer2006/hopper/internal/testutil"
)

func TestLiveATOPSSIGTERM(t *testing.T) {
	requireDisruptive(t)
	_ = requireCompose(t)

	cases := [...]struct {
		service    string
		stopSec    int
		maxElapsed time.Duration
	}{
		{service: "worker", stopSec: 40, maxElapsed: 40 * time.Second},
		{service: "api", stopSec: 20, maxElapsed: 25 * time.Second},
	}

	for _, tc := range cases {
		t.Run(tc.service, func(t *testing.T) {
			elapsed := composeStopStart(t, tc.service, tc.stopSec)
			if elapsed > tc.maxElapsed {
				t.Fatalf("%s stop took %s, want <=%s", tc.service, elapsed, tc.maxElapsed)
			}

			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			defer cancel()

			if !pollHealthz(ctx) {
				t.Fatalf("healthz down after %s start", tc.service)
			}
		})
	}
}

func requireDisruptive(t *testing.T) {
	t.Helper()

	if os.Getenv("HOPPER_INT_DISRUPTIVE") != "1" {
		t.Skip("set HOPPER_INT_DISRUPTIVE=1 to run AT-OPS compose stop")
	}
}

func composeStopStart(t *testing.T, service string, stopTimeoutSec int) time.Duration {
	t.Helper()

	compose := filepath.Join(testutil.ModuleRoot(t), "deploy", "compose.yaml")
	started := time.Now()
	stop := exec.CommandContext(
		t.Context(),
		"docker",
		"compose",
		"-f",
		compose,
		"stop",
		"-t",
		strconv.Itoa(stopTimeoutSec),
		service,
	)
	out, err := stop.CombinedOutput()
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("compose stop %s: %v %s", service, err, redactSecrets.ReplaceAllString(string(out), "[redacted]"))
	}

	start := exec.CommandContext(t.Context(), "docker", "compose", "-f", compose, "start", service)
	out, err = start.CombinedOutput()
	if err != nil {
		t.Fatalf("compose start %s: %v %s", service, err, redactSecrets.ReplaceAllString(string(out), "[redacted]"))
	}

	return elapsed
}
