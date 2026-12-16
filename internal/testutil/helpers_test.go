package testutil_test

import (
	"context"
	"errors"
	"os"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"

	"github.com/flexer2006/hopper/internal/platform"
	"github.com/flexer2006/hopper/internal/testutil"
)

type stubGraph struct {
	err, startErr, stopErr error
	started, stopped       bool
}

func (s *stubGraph) Err() error { return s.err }

func (s *stubGraph) Start(_ context.Context) error {
	s.started = true

	return s.startErr
}

func (s *stubGraph) Stop(_ context.Context) error {
	s.stopped = true

	return s.stopErr
}

func leakUnreachableGoroutine() {
	ch := make(chan struct{})
	<-ch
}

func TestStartStop(t *testing.T) {
	t.Parallel()

	graphErr := errors.New("graph")
	startErr := errors.New("start")
	stopErr := errors.New("stop")

	t.Run("ok", func(t *testing.T) {
		t.Parallel()

		app := new(stubGraph)
		if err := testutil.StartStop(t.Context(), app); err != nil {
			t.Fatal(err)
		}

		if !app.started || !app.stopped {
			t.Fatalf("started=%v stopped=%v", app.started, app.stopped)
		}
	})

	t.Run("graph error skips start", func(t *testing.T) {
		t.Parallel()

		app := new(stubGraph{err: graphErr})
		if err := testutil.StartStop(t.Context(), app); !errors.Is(err, graphErr) {
			t.Fatalf("err = %v, want graph", err)
		}

		if app.started || app.stopped {
			t.Fatalf("started=%v stopped=%v", app.started, app.stopped)
		}
	})

	t.Run("start error skips stop", func(t *testing.T) {
		t.Parallel()

		app := new(stubGraph{startErr: startErr})
		if err := testutil.StartStop(t.Context(), app); !errors.Is(err, startErr) {
			t.Fatalf("err = %v, want start", err)
		}

		if !app.started || app.stopped {
			t.Fatalf("started=%v stopped=%v", app.started, app.stopped)
		}
	})

	t.Run("stop error", func(t *testing.T) {
		t.Parallel()

		app := new(stubGraph{stopErr: stopErr})
		if err := testutil.StartStop(t.Context(), app); !errors.Is(err, stopErr) {
			t.Fatalf("err = %v, want stop", err)
		}
	})
}

func TestStartStopCycles(t *testing.T) {
	t.Parallel()

	zeroApp := new(stubGraph)
	if err := testutil.StartStopCycles(t.Context(), zeroApp, 0); err != nil {
		t.Fatal(err)
	}

	if !zeroApp.started || !zeroApp.stopped {
		t.Fatalf("n=0 started=%v stopped=%v", zeroApp.started, zeroApp.stopped)
	}

	app := new(stubGraph)
	if err := testutil.StartStopCycles(t.Context(), app, 2); err != nil {
		t.Fatal(err)
	}

	if !app.started || !app.stopped {
		t.Fatalf("started=%v stopped=%v", app.started, app.stopped)
	}

	fail := new(stubGraph{startErr: errors.New("start")})
	if err := testutil.StartStopCycles(t.Context(), fail, 2); err == nil {
		t.Fatal("want cycle error")
	}
}

func TestStartStopCyclesSynctest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		app := new(stubGraph)

		if err := testutil.StartStopCycles(t.Context(), app, 3); err != nil {
			t.Fatalf("StartStopCycles: %v", err)
		}

		synctest.Wait()

		if !app.started || !app.stopped {
			t.Fatalf("started=%v stopped=%v", app.started, app.stopped)
		}
	})
}

func TestWriteTempConfig(t *testing.T) {
	t.Parallel()

	token := testutil.ValidToken()

	path, err := testutil.WriteTempConfig(t.TempDir(), token)
	if err != nil {
		t.Fatal(err)
	}

	cfg, err := platform.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.APIToken != token {
		t.Fatalf("APIToken = %q", cfg.APIToken)
	}
}

func TestIsShutdownSignal(t *testing.T) {
	t.Parallel()

	if !testutil.IsShutdownSignal(unix.SIGTERM) || !testutil.IsShutdownSignal(unix.SIGINT) ||
		!testutil.IsShutdownSignal(os.Interrupt) {
		t.Fatal("SIGTERM, SIGINT, and os.Interrupt must be recognized shutdown signals")
	}

	if testutil.IsShutdownSignal(unix.SIGUSR1) {
		t.Fatal("SIGUSR1 must not be recognized as a shutdown signal")
	}
}

func TestGoroutineLeakDiagnostics(t *testing.T) {
	t.Parallel()

	if testutil.GoroutineCount() == 0 {
		t.Fatal("GoroutineCount() = 0, want > 0")
	}

	before, err := testutil.DetectLeakedGoroutines()
	if err != nil {
		t.Fatalf("DetectLeakedGoroutines(before): %v", err)
	}

	if before.Count != 0 {
		t.Fatalf("initial leaked = %d, profile:\n%s", before.Count, before.Profile)
	}

	go leakUnreachableGoroutine()

	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()

	for range 20 {
		runtime.Gosched()
		runtime.GC()

		after, detectErr := testutil.DetectLeakedGoroutines()
		if detectErr != nil {
			t.Fatalf("DetectLeakedGoroutines(after): %v", detectErr)
		}

		if after.Count > before.Count && strings.Contains(after.Profile, "leakUnreachableGoroutine") {
			return
		}

		select {
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		case <-ticker.C:
		}
	}

	after, err := testutil.DetectLeakedGoroutines()
	if err != nil {
		t.Fatalf("DetectLeakedGoroutines(final): %v", err)
	}

	t.Fatalf("expected goroutineleak profile to detect leaked goroutine, got count=%d:\n%s", after.Count, after.Profile)
}

func TestFrozenClockAndMapKeys(t *testing.T) {
	t.Parallel()

	start := testutil.BaseTime()
	clk := testutil.NewFrozenClock(start)

	if !clk.Now().Equal(start) {
		t.Fatalf("Now() = %v, want %v", clk.Now(), start)
	}

	clk.Add(5 * time.Minute)

	if !clk.Now().Equal(start.Add(5 * time.Minute)) {
		t.Fatalf("after Add = %v", clk.Now())
	}

	keys := testutil.MapKeys(map[string]int{"b": 2, "a": 1})
	slices.Sort(keys)

	if !slices.Equal(keys, []string{"a", "b"}) {
		t.Fatalf("MapKeys() = %v", keys)
	}
}
