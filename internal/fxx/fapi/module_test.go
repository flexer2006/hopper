package fapi_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.uber.org/fx"
	"go.uber.org/goleak"

	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/fxx/fapi"
	"github.com/flexer2006/hopper/internal/fxx/fboot"
	"github.com/flexer2006/hopper/internal/platform"
	"github.com/flexer2006/hopper/internal/query"
	"github.com/flexer2006/hopper/internal/replay"
	"github.com/flexer2006/hopper/internal/testutil"
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
)

type nopPublisher struct{}

type blockingEnqueueStore struct {
	*persistmem.Store

	entered chan struct{}
	release chan struct{}
}

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func bindAPI(t *testing.T) {
	t.Helper()

	path, err := testutil.WriteTempConfig(t.TempDir(), testutil.ValidToken())
	if err != nil {
		t.Fatal(err)
	}

	t.Setenv(platform.ConfigFileEnv, path)
	t.Setenv(platform.HTTPAddrEnv, "127.0.0.1:0")
}

func TestNewAppStartStop(t *testing.T) {
	bindAPI(t)
	t.Setenv(platform.HTTPAddrEnv, "127.0.0.1:0")

	err := testutil.StartStop(t.Context(), fapi.NewApp(fx.NopLogger))
	if err != nil {
		t.Fatal(err)
	}
}

func TestNewAppRejectsShortToken(t *testing.T) {
	path, err := testutil.WriteTempConfig(t.TempDir(), "short")
	if err != nil {
		t.Fatal(err)
	}

	t.Setenv(platform.ConfigFileEnv, path)
	t.Setenv(platform.HTTPAddrEnv, "127.0.0.1:0")

	err = fapi.NewApp(fx.NopLogger).Start(t.Context())
	if err == nil {
		t.Fatal("expected start error for short token")
	}
}

func TestNewAppStopTimeoutIncludesHeadroom(t *testing.T) {
	bindAPI(t)
	t.Setenv(platform.APIShutdownTimeoutEnv, "5s")

	app := fapi.NewApp(fx.NopLogger)
	if app.StopTimeout() != 9*time.Second {
		t.Fatalf("StopTimeout = %s, want 9s (5s + 4s headroom)", app.StopTimeout())
	}
}

func (nopPublisher) PublishJob(_ context.Context, _, _ string) error {
	return nil
}

func (nopPublisher) PublishKnownDLQ(_ context.Context, _ string, _ int, _ string) error {
	return nil
}

func newTestAPIApp(st *persistmem.Store, enq ...enqueue.Store) *fx.App {
	enqStore := enqueue.Store(st)
	if len(enq) > 0 && enq[0] != nil {
		enqStore = enq[0]
	}

	return fapi.NewApp(
		fx.NopLogger,
		fx.Provide(func() dispatch.Jobs { return st }),
		fx.Provide(func() dispatch.Publisher { return nopPublisher{} }),
		fx.Provide(func() enqueue.Store { return enqStore }),
		fx.Provide(func() query.Store { return st }),
		fx.Provide(func() replay.Store { return st }),
	)
}

func TestNewAppRelayLifecycle(t *testing.T) {
	bindAPI(t)
	t.Setenv(platform.HTTPAddrEnv, "127.0.0.1:0")

	st := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, 30*time.Second)

	err := testutil.StartStop(t.Context(), newTestAPIApp(st))
	if err != nil {
		t.Fatal(err)
	}
}

func TestNewAppStartStopCycles(t *testing.T) {
	bindAPI(t)
	t.Setenv(platform.HTTPAddrEnv, "127.0.0.1:0")

	st := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, 30*time.Second)

	app := newTestAPIApp(st)

	err := testutil.StartStopCycles(t.Context(), app, 3)
	if err != nil {
		t.Fatal(err)
	}

	rep, err := testutil.DetectLeakedGoroutines()
	if err != nil {
		t.Fatal(err)
	}

	if rep.Count != 0 {
		t.Fatalf("leaked goroutines = %d:\n%s", rep.Count, rep.Profile)
	}
}

func (b *blockingEnqueueStore) Insert(ctx context.Context, rec enqueue.Record) error {
	close(b.entered)
	<-b.release

	return b.Store.Insert(ctx, rec)
}

func TestInFlightHTTPCompletesOnShutdownATOPS03(t *testing.T) {
	var lc net.ListenConfig

	probeLn, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	addr := probeLn.Addr().String()
	if closeErr := probeLn.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}

	bindAPI(t)
	t.Setenv(platform.HTTPAddrEnv, addr)
	t.Setenv(platform.APIShutdownTimeoutEnv, "3s")

	base := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, 30*time.Second)
	st := &blockingEnqueueStore{
		Store:   base,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}

	app := newTestAPIApp(st.Store, st)
	if err := app.Err(); err != nil {
		t.Fatal(err)
	}

	proc := fboot.NewProcess(app)
	procCtx, procCancel := context.WithCancel(t.Context())
	defer procCancel()

	procDone := make(chan error, 1)
	go func() {
		procDone <- platform.RunProcessWithContext(procCtx, "api", proc)
	}()

	transport := &http.Transport{DisableKeepAlives: true}
	client := &http.Client{Timeout: 5 * time.Second, Transport: transport}
	defer transport.CloseIdleConnections()

	deadline := time.Now().Add(3 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for time.Now().Before(deadline) {
		req, reqErr := http.NewRequestWithContext(
			t.Context(),
			http.MethodGet,
			"http://"+addr+"/healthz",
			http.NoBody,
		)
		if reqErr != nil {
			t.Fatal(reqErr)
		}

		resp, doErr := client.Do(req)
		if doErr == nil {
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Fatal(closeErr)
			}

			break
		}

		select {
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		case <-ticker.C:
		}
	}

	type httpRes struct {
		err    error
		id     string
		status int
	}

	reqDone := make(chan httpRes, 1)
	go func() {
		body := `{"type":"http_post","target":"https://example.invalid/webhook","payload":{"n":1}}`
		req, reqErr := http.NewRequestWithContext(
			t.Context(),
			http.MethodPost,
			"http://"+addr+"/v1/jobs",
			strings.NewReader(body),
		)
		if reqErr != nil {
			reqDone <- httpRes{err: reqErr}

			return
		}

		req.Header.Set("Authorization", "Bearer "+testutil.ValidToken())
		req.Header.Set("Idempotency-Key", "at-ops-03")
		req.Header.Set("Content-Type", "application/json")

		resp, doErr := client.Do(req)
		if doErr != nil {
			reqDone <- httpRes{err: doErr}

			return
		}
		raw, readErr := io.ReadAll(resp.Body)
		closeErr := resp.Body.Close()
		if readErr != nil {
			reqDone <- httpRes{status: resp.StatusCode, err: readErr}

			return
		}
		if closeErr != nil {
			reqDone <- httpRes{status: resp.StatusCode, err: closeErr}

			return
		}

		var out struct {
			ID string `json:"id"`
		}

		unmarshalErr := jsonv2.Unmarshal(raw, &out)
		reqDone <- httpRes{status: resp.StatusCode, id: out.ID, err: unmarshalErr}
	}()

	<-st.entered

	procCancel()

	shutdownProbe := time.NewTimer(30 * time.Millisecond)
	defer shutdownProbe.Stop()

	select {
	case err := <-procDone:
		t.Fatalf("process exited before in-flight HTTP completed: %v", err)
	case <-shutdownProbe.C:
	}

	close(st.release)

	res := <-reqDone
	if res.err != nil {
		t.Fatalf("unexpected error: %v", res.err)
	}
	if res.status != http.StatusAccepted || len(res.id) != 24 {
		t.Fatalf("in-flight HTTP during shutdown = %+v, want 202 with id (AT-OPS-03)", res)
	}

	if err := <-procDone; err != nil {
		t.Fatalf("RunProcessWithContext err = %v", err)
	}
}
