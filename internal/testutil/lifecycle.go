package testutil

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"runtime/metrics"
	"runtime/pprof"
	"testing"

	"go.uber.org/goleak"
	"golang.org/x/sys/unix"
)

type Graph interface {
	Err() error
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

type LeakReport struct {
	Profile string
	Count   int
}

const (
	goroutineMetricName = "/sched/goroutines:goroutines"
	goroutineLeakProf   = "goroutineleak"
)

var ErrLeakProfileMissing = errors.New("goroutineleak profile unavailable")

func VerifyTestMain(m *testing.M, extra ...goleak.Option) {
	goleak.VerifyTestMain(m, extra...)
}

func IsShutdownSignal(sig os.Signal) bool {
	return sig == unix.SIGTERM || sig == unix.SIGINT || sig == os.Interrupt
}

func StartStop(ctx context.Context, app Graph) error {
	err := app.Err()
	if err != nil {
		return fmt.Errorf("graph: %w", err)
	}

	err = app.Start(ctx)
	if err != nil {
		return fmt.Errorf("start: %w", err)
	}

	err = app.Stop(ctx)
	if err != nil {
		return fmt.Errorf("stop: %w", err)
	}

	return nil
}

func StartStopCycles(ctx context.Context, app Graph, n int) error {
	if n < 1 {
		n = 1
	}

	for cycle := range n {
		err := StartStop(ctx, app)
		if err != nil {
			return fmt.Errorf("cycle %d start/stop: %w", cycle, err)
		}
	}

	return nil
}

func GoroutineCount() uint64 {
	samples := [1]metrics.Sample{{Name: goroutineMetricName, Value: metrics.Value{}}}
	metrics.Read(samples[:])

	if samples[0].Value.Kind() == metrics.KindUint64 {
		return samples[0].Value.Uint64()
	}

	return 0
}

func DetectLeakedGoroutines() (LeakReport, error) {
	prof := pprof.Lookup(goroutineLeakProf)
	if prof == nil {
		return LeakReport{Profile: "", Count: 0}, ErrLeakProfileMissing
	}

	var buf bytes.Buffer

	err := prof.WriteTo(&buf, 1)
	if err != nil {
		return LeakReport{Profile: "", Count: 0}, fmt.Errorf("write goroutineleak profile: %w", err)
	}

	return LeakReport{
		Profile: buf.String(),
		Count:   prof.Count(),
	}, nil
}
