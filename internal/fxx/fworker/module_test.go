package fworker_test

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/fx"
	"go.uber.org/goleak"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/fxx/fworker"
	"github.com/flexer2006/hopper/internal/platform"
	"github.com/flexer2006/hopper/internal/testutil"
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
	"github.com/flexer2006/hopper/internal/worker"
)

type nopPublisher struct{}

type blockSource struct{}

type okHTTP struct{}

type ackDelivery struct {
	done chan struct{}
	body []byte
}

type onceSource struct {
	msg  worker.Delivery
	sent atomic.Bool
}

func (nopPublisher) PublishJob(_ context.Context, _, _ string) error { return nil }

func (nopPublisher) PublishKnownDLQ(_ context.Context, _ string, _ int, _ string) error { return nil }

func (blockSource) Next(ctx context.Context) (worker.Delivery, error) {
	<-ctx.Done()

	return nil, ctx.Err()
}

func (okHTTP) Post(_ context.Context, _ deliver.HTTPRequest) (deliver.HTTPResult, error) {
	return deliver.HTTPResult{StatusCode: http.StatusOK}, nil
}

func (d *ackDelivery) Body() []byte { return d.body }

func (d *ackDelivery) Ack() error {
	select {
	case <-d.done:
	default:
		close(d.done)
	}

	return nil
}

func (d *ackDelivery) Nack(_ bool) error { return nil }

func (s *onceSource) Next(ctx context.Context) (worker.Delivery, error) {
	if s.sent.CompareAndSwap(false, true) {
		return s.msg, nil
	}

	<-ctx.Done()

	return nil, ctx.Err()
}

func bindWorker(t *testing.T) {
	t.Helper()

	path, err := testutil.WriteTempConfig(t.TempDir(), testutil.ValidToken())
	if err != nil {
		t.Fatal(err)
	}

	t.Setenv(platform.ConfigFileEnv, path)
}

func frozenMemory() *persistmem.Store {
	return persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, 30*time.Second)
}

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestNewAppStartStop(t *testing.T) { //nolint:paralleltest // t.Setenv is process-wide
	bindWorker(t)

	st := frozenMemory()

	err := testutil.StartStop(t.Context(), fworker.NewApp(
		fx.NopLogger,
		fx.Provide(func() deliver.Jobs { return st }),
		fx.Provide(func() worker.Source { return blockSource{} }),
	))
	if err != nil {
		t.Fatal(err)
	}
}

func TestNewAppRequiresWorkerDependencies(t *testing.T) { //nolint:paralleltest // t.Setenv is process-wide
	bindWorker(t)

	app := fworker.NewApp(fx.NopLogger)
	if app.Err() == nil {
		t.Fatal("expected missing deliver.Jobs / worker.Source error without optional tags")
	}
}

func TestNewAppStopTimeoutIncludesHeadroom(t *testing.T) {
	bindWorker(t)
	t.Setenv(platform.WorkerShutdownTimeoutEnv, "8s")

	st := frozenMemory()

	app := fworker.NewApp(
		fx.NopLogger,
		fx.Provide(func() deliver.Jobs { return st }),
		fx.Provide(func() worker.Source { return blockSource{} }),
	)
	if app.StopTimeout() != 12*time.Second {
		t.Fatalf("StopTimeout = %s, want 12s (8s + 4s headroom)", app.StopTimeout())
	}
}

func newTestWorkerApp(st *persistmem.Store) *fx.App {
	return fworker.NewApp(
		fx.NopLogger,
		fx.Provide(func() dispatch.Jobs { return st }),
		fx.Provide(func() deliver.Jobs { return st }),
		fx.Provide(func() dispatch.Publisher { return nopPublisher{} }),
		fx.Provide(func() worker.Source { return blockSource{} }),
	)
}

func TestNewAppConsumeLifecycle(t *testing.T) { //nolint:paralleltest // t.Setenv is process-wide
	bindWorker(t)

	st := frozenMemory()

	err := testutil.StartStop(t.Context(), newTestWorkerApp(st))
	if err != nil {
		t.Fatal(err)
	}
}

func TestNewAppConsumeWithoutPublisherAcks(t *testing.T) { //nolint:paralleltest // t.Setenv is process-wide
	bindWorker(t)

	st := frozenMemory()
	err := st.Insert(t.Context(), enqueue.Record{
		Payload:     []byte(`{"n":1}`),
		ID:          "aaaaaaaaaaaaaaaaaaaaaaaa",
		Target:      "https://example.com/hook",
		ProducerKey: "idem-fworker",
		RequestHash: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		Type:        domain.TypeHTTPPost,
		MaxAttempts: 5,
	})
	if err != nil {
		t.Fatal(err)
	}

	body, err := broker.MarshalEnqueue("aaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	src := &onceSource{msg: &ackDelivery{body: body, done: done}}
	app := fworker.NewApp(
		fx.NopLogger,
		fx.Provide(func() deliver.Jobs { return st }),
		fx.Provide(func() worker.Source { return src }),
		fx.Decorate(func(_ deliver.HTTP) deliver.HTTP { return okHTTP{} }),
	)

	err = app.Err()
	if err != nil {
		t.Fatal(err)
	}

	err = app.Start(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		stopErr := app.Stop(context.WithoutCancel(t.Context()))
		if stopErr != nil {
			t.Errorf("Stop() err = %v", stopErr)
		}
	})

	wait, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	select {
	case <-done:
	case <-wait.Done():
		t.Fatal("ack not observed")
	}

	got, err := st.Get(t.Context(), "aaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Status != domain.StatusSucceeded {
		t.Fatalf("Get() = %+v err=%v", got, err)
	}
}

func TestNewAppRelayLifecycle(t *testing.T) { //nolint:paralleltest // t.Setenv is process-wide
	bindWorker(t)

	st := frozenMemory()

	err := testutil.StartStop(t.Context(), newTestWorkerApp(st))
	if err != nil {
		t.Fatal(err)
	}
}

func TestNewAppStartStopCycles(t *testing.T) { //nolint:paralleltest // t.Setenv is process-wide
	bindWorker(t)

	st := frozenMemory()

	app := newTestWorkerApp(st)

	err := testutil.StartStopCycles(t.Context(), app, 3)
	if err != nil {
		t.Fatal(err)
	}

	if testutil.GoroutineCount() == 0 {
		t.Fatal("GoroutineCount() = 0, want > 0")
	}

	rep, err := testutil.DetectLeakedGoroutines()
	if err != nil {
		t.Fatal(err)
	}

	if rep.Count != 0 {
		t.Fatalf("leaked goroutines = %d:\n%s", rep.Count, rep.Profile)
	}
}
