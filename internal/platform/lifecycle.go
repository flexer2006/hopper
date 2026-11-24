package platform

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"time"

	"golang.org/x/sys/unix"
)

type Graph interface {
	Err() error
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

type ShutdownSignal struct {
	Signal   os.Signal
	ExitCode int
}

type Process interface {
	Graph
	StartTimeout() time.Duration
	StopTimeout() time.Duration
	Wait() <-chan ShutdownSignal
}

func ShutdownSignals() []os.Signal {
	return []os.Signal{unix.SIGTERM, unix.SIGINT}
}

func NotifyShutdown(ctx context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(ctx, ShutdownSignals()...)
}

func RunProcess(name string, app Process) error {
	sigCtx, stop := NotifyShutdown(context.Background())
	defer stop()

	return RunProcessWithContext(sigCtx, name, app)
}

func RunProcessWithContext(ctx context.Context, name string, app Process) error {
	err := app.Err()
	if err != nil {
		return fmt.Errorf("%s fx graph: %w", name, err)
	}

	startCtx, startCancel := context.WithTimeout(context.WithoutCancel(ctx), app.StartTimeout())
	defer startCancel()

	startErr := app.Start(startCtx)
	if startErr != nil {
		return fmt.Errorf("%s fx start: %w", name, startErr)
	}

	var exitCode int

	select {
	case sig := <-app.Wait():
		exitCode = sig.ExitCode
	case <-ctx.Done():
	}

	stopCtx, stopCancel := context.WithTimeout(context.WithoutCancel(ctx), app.StopTimeout())
	defer stopCancel()

	stopErr := app.Stop(stopCtx)

	var exitErr error
	if exitCode != 0 {
		exitErr = fmt.Errorf("%s exit code %d: %w", name, exitCode, ErrExitCode)
	}

	if stopErr != nil {
		return errors.Join(fmt.Errorf("%s fx stop: %w", name, stopErr), exitErr)
	}

	return exitErr
}
