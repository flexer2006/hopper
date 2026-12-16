package fworker //nolint:testpackage // unexported holders, source, health probe, and bind options

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/persist"
	"github.com/flexer2006/hopper/internal/platform"
	"github.com/flexer2006/hopper/internal/testutil"
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
	"github.com/flexer2006/hopper/internal/worker"
)

type ports struct {
	fx.In

	DispatchPub  dispatch.Publisher
	Jobs         deliver.Jobs
	DispatchJobs dispatch.Jobs
	Source       worker.Source
	Pub          *broker.Publisher
	Holder       *relayHolder
}

type shutdownWatch struct {
	inner fx.Shutdowner
	seen  chan struct{}
}

type closedSource struct{}

type blockingHTTP struct {
	started chan struct{}
	release chan struct{}
}

type cancelTrackingSource struct {
	msg worker.Delivery

	canceledCh chan struct{}
	sent       atomic.Bool
	canceled   atomic.Bool
}

type nopAckDelivery struct {
	acked chan struct{}
	body  []byte
}

const (
	standaloneMongoURI = "mongodb://mongo:27017"
	validAMQPURI       = "amqp://rabbitmq:5672/"
)

func (w shutdownWatch) Shutdown(opts ...fx.ShutdownOption) error {
	select {
	case w.seen <- struct{}{}:
	default:
	}

	return w.inner.Shutdown(opts...)
}

func watchShutdown(seen chan struct{}) fx.Option {
	return fx.Decorate(func(inner fx.Shutdowner) fx.Shutdowner {
		return shutdownWatch{inner: inner, seen: seen}
	})
}

func (closedSource) Next(_ context.Context) (worker.Delivery, error) {
	return nil, errDeliveriesClosed
}

func (b *blockingHTTP) Post(_ context.Context, _ deliver.HTTPRequest) (deliver.HTTPResult, error) {
	close(b.started)
	<-b.release

	return deliver.HTTPResult{StatusCode: http.StatusOK}, nil
}

func (s *cancelTrackingSource) Next(ctx context.Context) (worker.Delivery, error) {
	if s.sent.CompareAndSwap(false, true) {
		return s.msg, nil
	}

	<-ctx.Done()

	return nil, ctx.Err()
}

func (s *cancelTrackingSource) CancelConsumer() error {
	s.canceled.Store(true)

	select {
	case <-s.canceledCh:
	default:
		close(s.canceledCh)
	}

	return nil
}

func (d *nopAckDelivery) Body() []byte { return d.body }

func (d *nopAckDelivery) Ack() error {
	select {
	case <-d.acked:
	default:
		close(d.acked)
	}

	return nil
}

func (d *nopAckDelivery) Nack(_ bool) error { return nil }

func writeConfig(t *testing.T, extra string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "hopper.yaml")

	err := os.WriteFile(path, []byte(testutil.MinimalYAML(testutil.ValidToken())+extra), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	return path
}

func TestBindPortsWithFakesStartStopTwice(t *testing.T) {
	t.Setenv(platform.ConfigFileEnv, writeConfig(t, ""))

	store := new(persist.Store)
	sess := broker.NewSession(broker.SessionConfig{
		URI:     validAMQPURI,
		Consume: true,
	})

	var got ports

	app := NewApp(
		fx.NopLogger,
		fx.Supply(store, sess),
		bindPorts(),
		fx.Populate(&got),
	)

	err := app.Err()
	if err != nil {
		t.Fatalf("graph: %v", err)
	}

	if got.Jobs != store {
		t.Fatal("deliver.Jobs not bound to the supplied *persist.Store")
	}

	if got.DispatchJobs != store {
		t.Fatal("dispatch.Jobs not bound to the supplied *persist.Store")
	}

	if got.Pub == nil || got.Pub != sess.Publisher() {
		t.Fatal("*broker.Publisher must be the supervised session publisher (aux DLQ)")
	}

	if got.DispatchPub == nil || got.DispatchPub != sess.Publisher() {
		t.Fatal("dispatch.Publisher must be the supervised session publisher (ADR-001 relay)")
	}

	if got.Holder == nil || got.Holder.relay == nil {
		t.Fatal("relay holder must be started in the worker graph (FR-34 / NFR-15)")
	}

	src, ok := got.Source.(*amqpSource)
	if !ok || src.session != sess {
		t.Fatalf("worker.Source = %T, want *amqpSource over supervised session", got.Source)
	}

	err = testutil.StartStopCycles(t.Context(), app, 2)
	if err != nil {
		t.Fatal(err)
	}
}

func TestProductionFailsFastWithoutInfrastructure(t *testing.T) {
	t.Setenv(platform.ConfigFileEnv, writeConfig(t, ""))

	err := NewApp(fx.NopLogger, Production()).Err()
	if !errors.Is(err, platform.ErrConfig) {
		t.Fatalf("Production without URIs err = %v, want ErrConfig", err)
	}
}

func TestProductionFailsFastOnStandaloneMongo(t *testing.T) {
	t.Setenv(platform.ConfigFileEnv, writeConfig(t, "mongo_uri: "+standaloneMongoURI+"\namqp_uri: "+validAMQPURI+"\n"))

	err := NewApp(fx.NopLogger, Production()).Err()
	if !errors.Is(err, persist.ErrStandalone) {
		t.Fatalf("Production with standalone mongo err = %v, want ErrStandalone", err)
	}
}

func TestAMQPSourceNextAndCancel(t *testing.T) {
	t.Parallel()

	t.Run("nil source is unavailable", func(t *testing.T) {
		t.Parallel()

		var src *amqpSource

		_, err := src.Next(t.Context())
		if !errors.Is(err, broker.ErrUnavailable) {
			t.Fatalf("err = %v, want ErrUnavailable", err)
		}

		if err = src.CancelConsumer(); err != nil {
			t.Fatalf("nil CancelConsumer() = %v", err)
		}
	})

	t.Run("before Start has open deliveries channel and respects context cancel", func(t *testing.T) {
		t.Parallel()

		sess := broker.NewSession(broker.SessionConfig{
			URI:     validAMQPURI,
			Consume: true,
		})
		src := &amqpSource{session: sess}

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, err := src.Next(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}

		if err = src.CancelConsumer(); err != nil {
			t.Fatalf("CancelConsumer() = %v", err)
		}
	})

	t.Run("publisher-only session without deliveries is unavailable", func(t *testing.T) {
		t.Parallel()

		sess := broker.NewSession(broker.SessionConfig{URI: validAMQPURI})
		src := &amqpSource{session: sess}

		_, err := src.Next(t.Context())
		if !errors.Is(err, broker.ErrUnavailable) {
			t.Fatalf("err = %v, want ErrUnavailable", err)
		}
	})
}

func TestSessionPublisherBeforeStartUnavailable(t *testing.T) {
	t.Parallel()

	sess := broker.NewSession(broker.SessionConfig{
		URI:     validAMQPURI,
		Consume: true,
	})

	err := sess.Publisher().PublishJob(t.Context(), broker.QueueJobs, "aaaaaaaaaaaaaaaaaaaaaaaa")
	if !errors.Is(err, broker.ErrUnavailable) {
		t.Fatalf("publish before Start err = %v, want ErrUnavailable", err)
	}
}

func TestProductionSourceConfiguresSupervisedConsumerWithoutHTTPAPI(t *testing.T) {
	t.Parallel()

	fset := token.NewFileSet()

	file, err := parser.ParseFile(fset, "production.go", nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}

	for _, imp := range file.Imports {
		if imp.Path.Value == `"github.com/flexer2006/hopper/internal/httpapi"` {
			t.Fatal("fworker production.go must not import internal/httpapi")
		}
	}

	seen := map[string]bool{
		"OpenBrokerSession": false,
		"Deliveries":        false,
		"CancelConsumer":    false,
	}

	ast.Inspect(file, func(node ast.Node) bool {
		sel, ok := node.(*ast.SelectorExpr)
		if ok {
			if _, tracked := seen[sel.Sel.Name]; tracked {
				seen[sel.Sel.Name] = true
			}
		}

		return true
	})

	for name, found := range seen {
		if !found {
			t.Errorf("worker graph must keep %s via supervised broker.Session", name)
		}
	}
}

func TestUnexpectedSourceErrorShutsDownProcess(t *testing.T) {
	t.Setenv(platform.ConfigFileEnv, writeConfig(t, ""))

	st := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, 30*time.Second)

	seen := make(chan struct{}, 1)

	app := NewApp(
		fx.NopLogger,
		fx.Provide(func() deliver.Jobs { return st }),
		fx.Provide(func() worker.Source { return closedSource{} }),
		watchShutdown(seen),
	)

	err := app.Err()
	if err != nil {
		t.Fatalf("graph: %v", err)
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

	wait, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	select {
	case <-seen:
	case <-wait.Done():
		t.Fatal("Shutdowner.Shutdown was not called after the consume source closed")
	}
}

func TestOnStopCancelsConsumerBeforeInFlightDrain(t *testing.T) {
	t.Setenv(platform.ConfigFileEnv, writeConfig(t, ""))

	st := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, 30*time.Second)

	err := st.Insert(t.Context(), enqueue.Record{
		Payload:     []byte(`{"n":1}`),
		ID:          "aaaaaaaaaaaaaaaaaaaaaaaa",
		Target:      "https://example.com/hook",
		ProducerKey: "idem-cancel-order",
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

	acked := make(chan struct{})
	canceledCh := make(chan struct{})
	src := &cancelTrackingSource{
		msg:        &nopAckDelivery{body: body, acked: acked},
		canceledCh: canceledCh,
	}
	httpMock := &blockingHTTP{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	seenShutdown := make(chan struct{}, 1)

	app := NewApp(
		fx.NopLogger,
		fx.Provide(func() deliver.Jobs { return st }),
		fx.Provide(func() worker.Source { return src }),
		fx.Decorate(func(_ deliver.HTTP) deliver.HTTP { return httpMock }),
		watchShutdown(seenShutdown),
	)
	if err = app.Start(t.Context()); err != nil {
		t.Fatal(err)
	}

	<-httpMock.started

	stopDone := make(chan error, 1)

	go func() {
		stopDone <- app.Stop(context.WithoutCancel(t.Context()))
	}()

	select {
	case <-canceledCh:
	case <-time.After(2 * time.Second):
		t.Fatal("CancelConsumer was not invoked before in-flight HTTP attempt drained")
	}

	select {
	case err = <-stopDone:
		t.Fatalf("OnStop returned (%v) while in-flight HTTP attempt was still blocked", err)
	case <-time.After(30 * time.Millisecond):
	}

	close(httpMock.release)

	select {
	case <-acked:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight attempt did not finish and ack during drain")
	}

	select {
	case err = <-stopDone:
		if err != nil {
			t.Fatalf("Stop() = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Stop() did not finish after releasing in-flight attempt")
	}

	select {
	case <-seenShutdown:
		t.Fatal("graceful OnStop must not trigger Shutdowner.Shutdown")
	default:
	}
}

func TestHealthProbeSocketLifecycle(t *testing.T) {
	t.Parallel()

	sockPath := filepath.Join(t.TempDir(), "worker-health.sock")
	store := new(persist.Store)
	sess := broker.NewSession(broker.SessionConfig{URI: validAMQPURI, Consume: true})

	app := fx.New(
		fx.NopLogger,
		fx.Supply(store, sess, zap.NewNop()),
		fx.Invoke(func(lc fx.Lifecycle, st *persist.Store, s *broker.Session, log *zap.Logger) {
			bindHealthProbe(lc, sockPath, st, s, log)
		}),
	)
	if err := app.Err(); err != nil {
		t.Fatal(err)
	}

	if err := app.Start(t.Context()); err != nil {
		t.Fatal(err)
	}

	err := CheckHealthSocket(t.Context(), sockPath)
	if !errors.Is(err, errHealthProbe) {
		t.Fatalf("CheckHealthSocket with down deps = %v, want errHealthProbe", err)
	}

	if stopErr := app.Stop(t.Context()); stopErr != nil {
		t.Fatal(stopErr)
	}

	if err = CheckHealthSocket(t.Context(), sockPath); err == nil {
		t.Fatal("CheckHealthSocket after Stop = nil, want dial error")
	}
}

func TestAMQPDeliveryAckAndNackWithoutChannel(t *testing.T) {
	t.Parallel()

	deliv := &amqpDelivery{delivery: amqp.Delivery{Body: []byte(`{"job_id":"aaaaaaaaaaaaaaaaaaaaaaaa"}`)}}
	if string(deliv.Body()) != `{"job_id":"aaaaaaaaaaaaaaaaaaaaaaaa"}` {
		t.Fatalf("Body() = %q", deliv.Body())
	}

	if err := deliv.Ack(); !errors.Is(err, broker.ErrAckChannel) {
		t.Fatalf("Ack() = %v, want ErrAckChannel", err)
	}

	if err := deliv.Nack(true); !errors.Is(err, broker.ErrAckChannel) {
		t.Fatalf("Nack(true) = %v, want ErrAckChannel", err)
	}

	if err := deliv.Nack(false); !errors.Is(err, broker.ErrAckChannel) {
		t.Fatalf("Nack(false) = %v, want ErrAckChannel", err)
	}
}
