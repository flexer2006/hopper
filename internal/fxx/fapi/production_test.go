package fapi //nolint:testpackage // unexported holders, checkers, and bind options

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.uber.org/fx"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/httpapi"
	"github.com/flexer2006/hopper/internal/persist"
	"github.com/flexer2006/hopper/internal/platform"
	"github.com/flexer2006/hopper/internal/query"
	"github.com/flexer2006/hopper/internal/replay"
	"github.com/flexer2006/hopper/internal/testutil"
)

type ports struct {
	fx.In

	Jobs      dispatch.Jobs
	Enqueue   enqueue.Store
	Query     query.Store
	Replay    replay.Store
	Publisher dispatch.Publisher
	EnqSvc    *enqueue.Service
	QrySvc    *query.Service
	RplSvc    *replay.Service
	Holder    *relayHolder
	Checks    []httpapi.Checker `group:"health"`
}

const (
	standaloneMongoURI = "mongodb://mongo:27017"
	validAMQPURI       = "amqp://rabbitmq:5672/"
	loopbackAddr       = "127.0.0.1:0"
)

func writeConfig(t *testing.T, extra string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "hopper.yaml")

	err := os.WriteFile(path, []byte(testutil.MinimalYAML(testutil.ValidToken())+extra), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	return path
}

func checkNames(checks []httpapi.Checker) map[string]httpapi.Checker {
	byName := make(map[string]httpapi.Checker, len(checks))
	for _, item := range checks {
		byName[item.Name()] = item
	}

	return byName
}

func assertAMQPCheckerUnavailable(t *testing.T, c httpapi.Checker) {
	t.Helper()

	err := c.Check(t.Context())
	if !errors.Is(err, broker.ErrUnavailable) {
		t.Fatalf("Check() err = %v, want ErrUnavailable", err)
	}

	if errors.Is(err, broker.ErrNoConfirm) {
		t.Fatal("health must not reuse ErrNoConfirm for a missing connection")
	}
}

func TestBindPortsWithFakesStartStopTwice(t *testing.T) {
	t.Setenv(platform.ConfigFileEnv, writeConfig(t, ""))
	t.Setenv(platform.HTTPAddrEnv, loopbackAddr)

	store := new(persist.Store)
	sess := broker.NewSession(broker.SessionConfig{URI: validAMQPURI})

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

	if got.Jobs != store || got.Enqueue != store || got.Query != store || got.Replay != store {
		t.Fatalf("store ports not bound to the supplied *persist.Store: %+v", got)
	}

	if got.Publisher == nil || got.Publisher != sess.Publisher() {
		t.Fatal("dispatch.Publisher must be the supervised session publisher")
	}

	if got.EnqSvc == nil || got.QrySvc == nil || got.RplSvc == nil {
		t.Fatalf("services nil: enqueue=%v query=%v replay=%v", got.EnqSvc, got.QrySvc, got.RplSvc)
	}

	if got.Holder == nil || got.Holder.relay == nil {
		t.Fatal("relay holder empty although Jobs and Publisher are bound")
	}

	byName := checkNames(got.Checks)
	if len(byName) != 2 || byName["mongo"] == nil || byName["amqp"] == nil {
		t.Fatalf("health group = %v, want exactly mongo and amqp", byName)
	}

	assertAMQPCheckerUnavailable(t, byName["amqp"])

	if err = byName["mongo"].Check(t.Context()); !errors.Is(err, persist.ErrNotOpen) {
		t.Fatalf("mongo check on unopened store = %v, want ErrNotOpen (health must not lie)", err)
	}

	err = testutil.StartStopCycles(t.Context(), app, 2)
	if err != nil {
		t.Fatal(err)
	}
}

func TestProductionFailsFastWithoutInfrastructure(t *testing.T) {
	t.Setenv(platform.ConfigFileEnv, writeConfig(t, ""))
	t.Setenv(platform.HTTPAddrEnv, loopbackAddr)

	err := NewApp(fx.NopLogger, Production()).Err()
	if !errors.Is(err, platform.ErrConfig) {
		t.Fatalf("Production without URIs err = %v, want ErrConfig", err)
	}
}

func TestProductionFailsFastOnStandaloneMongo(t *testing.T) {
	t.Setenv(platform.ConfigFileEnv, writeConfig(t, "mongo_uri: "+standaloneMongoURI+"\namqp_uri: "+validAMQPURI+"\n"))
	t.Setenv(platform.HTTPAddrEnv, loopbackAddr)

	err := NewApp(fx.NopLogger, Production()).Err()
	if !errors.Is(err, persist.ErrStandalone) {
		t.Fatalf("Production with standalone mongo err = %v, want ErrStandalone", err)
	}
}

func TestAMQPCheckerReportsUnavailable(t *testing.T) {
	t.Parallel()

	assertAMQPCheckerUnavailable(t, (*amqpChecker)(nil))
	assertAMQPCheckerUnavailable(t, amqpHealth(nil))
	assertAMQPCheckerUnavailable(t, amqpHealth(broker.NewSession(broker.SessionConfig{URI: validAMQPURI})))
}

func TestSessionPublisherBeforeStartUnavailable(t *testing.T) {
	t.Parallel()

	sess := broker.NewSession(broker.SessionConfig{URI: validAMQPURI})

	err := sess.Publisher().PublishJob(t.Context(), broker.QueueJobs, "aaaaaaaaaaaaaaaaaaaaaaaa")
	if !errors.Is(err, broker.ErrUnavailable) {
		t.Fatalf("publish before Start err = %v, want ErrUnavailable", err)
	}
}

func TestMongoCheckerNilReturnsErrNotOpen(t *testing.T) {
	t.Parallel()

	var nilChecker *mongoChecker
	if err := nilChecker.Check(t.Context()); !errors.Is(err, persist.ErrNotOpen) {
		t.Fatalf("nil checker Check() err = %v, want ErrNotOpen", err)
	}

	checker := &mongoChecker{}
	if err := checker.Check(t.Context()); !errors.Is(err, persist.ErrNotOpen) {
		t.Fatalf("Check() err = %v, want ErrNotOpen", err)
	}
}

func TestCheckerNamesMatchHealthRegistry(t *testing.T) {
	t.Parallel()

	var (
		mongoC mongoChecker
		amqpC  amqpChecker
	)

	if mongoC.Name() != "mongo" || amqpC.Name() != "amqp" {
		t.Fatalf("names = %q %q, want mongo amqp", mongoC.Name(), amqpC.Name())
	}
}

func TestProductionSourceNeverConsumes(t *testing.T) {
	t.Parallel()

	fset := token.NewFileSet()

	file, err := parser.ParseFile(fset, "production.go", nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}

	ast.Inspect(file, func(node ast.Node) bool {
		sel, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}

		switch sel.Sel.Name {
		case "Consume", "PrepareWithPrefetch", "SetPrefetchCount", "Qos", "Deliveries", "CancelConsumer":
			t.Errorf("%s: API graph must not touch consumer plumbing (%s)", fset.Position(sel.Pos()), sel.Sel.Name)
		}

		return true
	})
}

func TestCheckHealthAddrAndURLMapping(t *testing.T) {
	t.Parallel()

	okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			http.NotFound(w, r)

			return
		}

		w.WriteHeader(http.StatusOK)
	}))
	defer okSrv.Close()

	addr := strings.TrimPrefix(okSrv.URL, "http://")
	if err := CheckHealthAddr(t.Context(), addr); err != nil {
		t.Fatalf("CheckHealthAddr(200) = %v", err)
	}

	failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer failSrv.Close()

	failAddr := strings.TrimPrefix(failSrv.URL, "http://")
	if err := CheckHealthAddr(t.Context(), failAddr); !errors.Is(err, errHealthStatus) {
		t.Fatalf("CheckHealthAddr(503) = %v, want errHealthStatus", err)
	}

	for _, tc := range [...]struct {
		in   string
		want string
	}{
		{in: "", want: "http://127.0.0.1:9999/healthz"},
		{in: ":9999", want: "http://127.0.0.1:9999/healthz"},
		{in: "0.0.0.0:8080", want: "http://127.0.0.1:8080/healthz"},
		{in: "[::]:9999", want: "http://[::1]:9999/healthz"},
	} {
		got, err := healthURLFromAddr(tc.in)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != tc.want {
			t.Fatalf("healthURLFromAddr(%q) = (%q, %v), want (%q, nil)", tc.in, got, err, tc.want)
		}
	}
}

func TestStopHeadroomPreservesRemainingHooks(t *testing.T) {
	t.Setenv(platform.ConfigFileEnv, writeConfig(t, ""))
	t.Setenv(platform.HTTPAddrEnv, loopbackAddr)
	t.Setenv(platform.APIShutdownTimeoutEnv, "40ms")

	var secondHookRan bool

	app := NewApp(
		fx.NopLogger,
		fx.Invoke(func(lc fx.Lifecycle) {
			lc.Append(fx.Hook{
				OnStop: func(ctx context.Context) error {
					secondHookRan = ctx.Err() == nil

					return nil
				},
			})
		}),
	)
	if err := app.Err(); err != nil {
		t.Fatal(err)
	}

	if err := app.Start(t.Context()); err != nil {
		t.Fatal(err)
	}

	if app.StopTimeout() != 40*time.Millisecond+apiStopHeadroom {
		t.Fatalf("StopTimeout() = %s, want %s", app.StopTimeout(), 40*time.Millisecond+apiStopHeadroom)
	}

	stopCtx, cancel := context.WithTimeout(t.Context(), app.StopTimeout())
	defer cancel()

	if err := app.Stop(stopCtx); err != nil {
		t.Fatal(err)
	}

	if !secondHookRan {
		t.Fatal("remaining OnStop hook did not observe live stop context")
	}

	srv := newHTTPServer(t.Context(), loopbackAddr, nil)
	if srv.BaseContext == nil || srv.BaseContext(nil) != t.Context() {
		t.Fatal("newHTTPServer BaseContext did not preserve baseCtx")
	}
}
