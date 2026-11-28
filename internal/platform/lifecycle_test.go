package platform_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/flexer2006/hopper/internal/platform"
)

type stubProcess struct {
	err      error
	startErr error
	stopErr  error
	wait     chan platform.ShutdownSignal
	startTo  time.Duration
	stopTo   time.Duration
	started  bool
	stopped  bool
}

func (s *stubProcess) Err() error { return s.err }

func (s *stubProcess) Start(_ context.Context) error {
	s.started = true

	return s.startErr
}

func (s *stubProcess) Stop(_ context.Context) error {
	s.stopped = true

	return s.stopErr
}

func (s *stubProcess) StartTimeout() time.Duration { return s.startTo }

func (s *stubProcess) StopTimeout() time.Duration { return s.stopTo }

func (s *stubProcess) Wait() <-chan platform.ShutdownSignal { return s.wait }

func TestRunProcess(t *testing.T) {
	t.Parallel()

	t.Run("ok", func(t *testing.T) {
		t.Parallel()

		wait := make(chan platform.ShutdownSignal)
		close(wait)

		app := new(stubProcess{
			startTo: time.Second,
			stopTo:  time.Second,
			wait:    wait,
		})

		err := platform.RunProcess("api", app)
		if err != nil {
			t.Fatal(err)
		}

		if !app.started || !app.stopped {
			t.Fatalf("started=%v stopped=%v", app.started, app.stopped)
		}
	})

	t.Run("graph error", func(t *testing.T) {
		t.Parallel()

		graphErr := errors.New("graph")
		app := new(stubProcess{
			err:     graphErr,
			startTo: time.Second,
			stopTo:  time.Second,
			wait:    make(chan platform.ShutdownSignal),
		})

		err := platform.RunProcess("api", app)
		if !errors.Is(err, graphErr) {
			t.Fatalf("err = %v, want graph", err)
		}
	})

	t.Run("start error", func(t *testing.T) {
		t.Parallel()

		startErr := errors.New("start boom")
		app := new(stubProcess{
			startErr: startErr,
			startTo:  time.Second,
			stopTo:   time.Second,
			wait:     make(chan platform.ShutdownSignal),
		})

		err := platform.RunProcessWithContext(t.Context(), "api", app)
		if !errors.Is(err, startErr) {
			t.Fatalf("err = %v, want startErr", err)
		}

		if !app.started || app.stopped {
			t.Fatalf("started=%v stopped=%v", app.started, app.stopped)
		}
	})

	t.Run("stop error", func(t *testing.T) {
		t.Parallel()

		wait := make(chan platform.ShutdownSignal)
		close(wait)

		stopErr := errors.New("stop boom")
		app := new(stubProcess{
			stopErr: stopErr,
			startTo: time.Second,
			stopTo:  time.Second,
			wait:    wait,
		})

		err := platform.RunProcessWithContext(t.Context(), "worker", app)
		if !errors.Is(err, stopErr) {
			t.Fatalf("err = %v, want stopErr", err)
		}

		if !app.started || !app.stopped {
			t.Fatalf("started=%v stopped=%v", app.started, app.stopped)
		}
	})

	t.Run("non-zero exit code runs stop and returns ErrExitCode", func(t *testing.T) {
		t.Parallel()

		wait := make(chan platform.ShutdownSignal, 1)
		wait <- platform.ShutdownSignal{ExitCode: 1}

		app := new(stubProcess{
			startTo: time.Second,
			stopTo:  time.Second,
			wait:    wait,
		})

		err := platform.RunProcessWithContext(t.Context(), "worker", app)
		if !errors.Is(err, platform.ErrExitCode) {
			t.Fatalf("err = %v, want ErrExitCode", err)
		}

		if !app.started || !app.stopped {
			t.Fatalf("started=%v stopped=%v", app.started, app.stopped)
		}
	})

	t.Run("non-zero exit code plus stop error joins both", func(t *testing.T) {
		t.Parallel()

		wait := make(chan platform.ShutdownSignal, 1)
		wait <- platform.ShutdownSignal{ExitCode: 2}

		stopErr := errors.New("stop boom")
		app := new(stubProcess{
			stopErr: stopErr,
			startTo: time.Second,
			stopTo:  time.Second,
			wait:    wait,
		})

		err := platform.RunProcessWithContext(t.Context(), "worker", app)
		if !errors.Is(err, stopErr) || !errors.Is(err, platform.ErrExitCode) {
			t.Fatalf("err = %v, want stopErr and ErrExitCode", err)
		}
	})

	t.Run("context cancel stops process cleanly", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		app := new(stubProcess{
			startTo: time.Second,
			stopTo:  time.Second,
			wait:    make(chan platform.ShutdownSignal),
		})

		err := platform.RunProcessWithContext(ctx, "worker", app)
		if err != nil {
			t.Fatalf("RunProcessWithContext: %v", err)
		}

		if !app.started || !app.stopped {
			t.Fatalf("started=%v stopped=%v", app.started, app.stopped)
		}
	})
}

func TestShutdownSignalsUnix(t *testing.T) {
	t.Parallel()

	sigs := platform.ShutdownSignals()
	if len(sigs) != 2 {
		t.Fatalf("len(ShutdownSignals) = %d, want 2", len(sigs))
	}

	sigCtx, stop := platform.NotifyShutdown(t.Context())
	if sigCtx.Err() != nil {
		stop()
		t.Fatalf("NotifyShutdown initial Err() = %v, want nil", sigCtx.Err())
	}

	stop()

	if !errors.Is(sigCtx.Err(), context.Canceled) {
		t.Fatalf("NotifyShutdown after stop() Err() = %v, want context.Canceled", sigCtx.Err())
	}
}
