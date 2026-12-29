package httpapi_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"
	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/httpapi"
	"github.com/flexer2006/hopper/internal/query"
	"github.com/flexer2006/hopper/internal/replay"
	"github.com/flexer2006/hopper/internal/testutil"
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
)

type recBroker struct {
	err error
	n   int
	mu  sync.Mutex
}

type errBody struct {
	Error string `json:"error"`
	Code  string `json:"code"`
	ID    string `json:"id"`
	Type  string `json:"type"`
	Title string `json:"title"`
}

type idBody struct {
	ID string `json:"id"`
}

type apiFixture struct {
	h   http.Handler
	st  *persistmem.Store
	pub *recBroker
	clk *testutil.FrozenClock
}

type staticCheck struct {
	err  error
	name string
}

type errReplayStore struct{ err error }

type cancelOnWriteStore struct {
	cancel context.CancelFunc
	id     string
}

type probePublisher struct {
	deadline time.Time
	ctxErr   error
	seen     int
	mu       sync.Mutex

	hasDeadline bool
}

type blockingProbe struct {
	started chan struct{}
	release chan struct{}
	name    string
	deadlns []time.Time
	mu      sync.Mutex
	calls   atomic.Int32
}

type failingStore struct{ err error }

const (
	testTarget = "https://example.invalid/webhook"
	createJSON = `{"type":"http_post","target":"https://example.invalid/webhook","payload":{"n":1}}`
	idemKey    = "order-1"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func (p *recBroker) PublishJob(_ context.Context, _, _ string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.n++

	return p.err
}

func (p *recBroker) PublishKnownDLQ(_ context.Context, _ string, _ int, _ string) error {
	return p.err
}

func (p *recBroker) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.n
}

func (s *cancelOnWriteStore) Insert(
	_ context.Context,
	_ enqueue.Record,
) error {
	s.cancel()

	return nil
}

func (s *cancelOnWriteStore) ByProducerKey(_ context.Context, _ string) (enqueue.Existing, error) {
	return enqueue.Existing{}, domain.ErrNotFound
}

func (s *cancelOnWriteStore) Replay(_ context.Context, rec replay.Request) (replay.Result, error) {
	s.cancel()

	return replay.Result{ID: rec.ID, Status: domain.StatusQueued, Cycle: 1, Generation: 1}, nil
}

func (p *probePublisher) Publish(
	ctx context.Context,
	_ dispatch.Intent,
) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.seen++
	p.ctxErr = ctx.Err()
	p.deadline, p.hasDeadline = ctx.Deadline()

	return nil
}

func (b *blockingProbe) Name() string { return b.name }

func (b *blockingProbe) Check(ctx context.Context) error {
	call := b.calls.Add(1)
	if dl, ok := ctx.Deadline(); ok {
		b.mu.Lock()
		b.deadlns = append(b.deadlns, dl)
		b.mu.Unlock()
	}

	if call == 1 && b.started != nil {
		close(b.started)
	}

	if b.release != nil {
		select {
		case <-b.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return nil
}

func newFixture(tb testing.TB) apiFixture {
	tb.Helper()

	return newFixtureLog(tb, nil)
}

func newFixtureLog(tb testing.TB, log *zap.Logger) apiFixture {
	tb.Helper()

	clk := testutil.NewFrozenClock(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	st := persistmem.New(clk.Now, 30*time.Second)
	broker := new(recBroker)

	rel := dispatch.NewRelay(st, broker, dispatch.Config{
		Interval: time.Hour,
		Healing:  30 * time.Second,
		Limit:    8,
	}, nil)
	h := httpapi.New(httpapi.Options{
		Log:             log,
		Now:             clk.Now,
		Enqueue:         enqueue.NewService(st, rel),
		Query:           query.NewService(st),
		Replay:          replay.NewService(st, rel),
		Checks:          []httpapi.Checker{staticCheck{name: "mongo"}, staticCheck{name: "amqp"}},
		Token:           testutil.ValidToken(),
		MaxRequestBytes: 512,
		MaxPayloadBytes: 256,
		JSONMaxDepth:    8,
		RateLimitRPM:    1000,
		RateLimitBurst:  100,
		TrustXFFHops:    0,
	})

	return apiFixture{h: h, st: st, pub: broker, clk: clk}
}

func (s staticCheck) Name() string { return s.name }

func (s staticCheck) Check(_ context.Context) error { return s.err }

func (s errReplayStore) Replay(_ context.Context, _ replay.Request) (replay.Result, error) {
	return replay.Result{}, s.err
}

func doReq(tb testing.TB, h http.Handler, method, path, token, key, body string) *http.Response {
	tb.Helper()

	req := httptest.NewRequestWithContext(tb.Context(), method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	res := rec.Result()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		tb.Fatal(err)
	}

	closeErr := res.Body.Close()
	if closeErr != nil {
		tb.Fatal(closeErr)
	}

	res.Body = io.NopCloser(bytes.NewReader(raw))

	return res
}

func claimJob(t *testing.T, fx apiFixture, id string) deliver.ClaimOut {
	t.Helper()

	out, err := fx.st.Claim(t.Context(), deliver.ClaimIn{ID: id, WorkerID: "w1"})
	if err != nil {
		t.Fatal(err)
	}

	return out
}

func claimDead(t *testing.T, fx apiFixture, id string) {
	t.Helper()

	out := claimJob(t, fx, id)

	_, err := fx.st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           id,
		FenceToken:   out.FenceToken,
		Status:       domain.StatusDead,
		AttemptsDone: 1,
		Cycle:        out.Cycle,
	})
	if err != nil {
		t.Fatal(err)
	}
}

func createJob(t *testing.T, fx apiFixture, key, payload string) string {
	t.Helper()

	created := doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), key, payload)
	defer closeBody(t, created)

	if created.StatusCode != http.StatusAccepted {
		t.Fatalf("create status = %d", created.StatusCode)
	}

	var body idBody

	err := jsonv2.UnmarshalRead(created.Body, &body)
	if err != nil {
		t.Fatal(err)
	}

	return body.ID
}

func createAndClaimDead(t *testing.T, fx apiFixture, key, payload string) string {
	t.Helper()

	id := createJob(t, fx, key, payload)
	claimDead(t, fx, id)

	return id
}

func decodeErr(t *testing.T, res *http.Response) errBody {
	t.Helper()

	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}

	closeErr := res.Body.Close()
	if closeErr != nil {
		t.Fatal(closeErr)
	}

	var body errBody

	err = jsonv2.Unmarshal(raw, &body)
	if err != nil {
		t.Fatalf("json %s: %v", raw, err)
	}

	if body.Type != "" || body.Title != "" {
		t.Fatalf("rfc7807 fields present: %+v", body)
	}

	return body
}

func TestCreateJobAccepted(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)

	res := doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, createJSON)
	defer closeBody(t, res)

	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d", res.StatusCode)
	}

	var body idBody

	err := jsonv2.UnmarshalRead(res.Body, &body)
	if err != nil {
		t.Fatal(err)
	}

	if len(body.ID) != 24 {
		t.Fatalf("id = %q", body.ID)
	}

	got, err := fx.st.Get(t.Context(), body.ID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Target != testTarget {
		t.Fatalf("stored = %+v %v", got, err)
	}

	existing, err := fx.st.ByProducerKey(t.Context(), idemKey)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if existing.DispatchStatus != "published" || fx.pub.count() != 1 {
		t.Fatalf("confirm published=%+v n=%d err=%v", existing, fx.pub.count(), err)
	}
}

func TestCreateJobIdempotentRetry(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)

	first := doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, createJSON)
	defer closeBody(t, first)

	var a idBody

	err := jsonv2.UnmarshalRead(first.Body, &a)
	if err != nil {
		t.Fatal(err)
	}

	second := doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, createJSON)
	defer closeBody(t, second)

	if second.StatusCode != http.StatusAccepted {
		t.Fatalf("retry status = %d", second.StatusCode)
	}

	var b idBody

	err = jsonv2.UnmarshalRead(second.Body, &b)
	if err != nil {
		t.Fatal(err)
	}

	if a.ID != b.ID {
		t.Fatalf("ids %s vs %s", a.ID, b.ID)
	}

	if fx.pub.count() != 1 {
		t.Fatalf("duplicate published n=%d", fx.pub.count())
	}
}

func TestCreateJobIdempotencyConflict(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)

	first := doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, createJSON)
	closeErr := first.Body.Close()
	if closeErr != nil {
		t.Fatal(closeErr)
	}

	other := `{"type":"http_post","target":"https://example.invalid/webhook","payload":{"n":2}}`
	res := doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, other)
	got := decodeErr(t, res)
	if res.StatusCode != http.StatusConflict || got.Code != "idempotency_conflict" {
		t.Fatalf("status=%d body=%+v", res.StatusCode, got)
	}
}

func TestCreateJobConfirmFail503(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)
	fx.pub.err = errors.New("nack")

	res := doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, createJSON)
	got := decodeErr(t, res)
	if res.StatusCode != http.StatusServiceUnavailable || got.Code != "service_unavailable" || got.ID == "" {
		t.Fatalf("status=%d body=%+v", res.StatusCode, got)
	}

	existing, err := fx.st.ByProducerKey(t.Context(), idemKey)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if existing.DispatchStatus != "pending" {
		t.Fatalf("failed confirm still pending=%+v err=%v", existing, err)
	}
}

func TestCreateJobRejectsInvalidRequests(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name  string
		token string
		key   string
		body  string

		wantCode   string
		wantStatus int
	}{
		{
			name:       "missing auth",
			token:      "",
			key:        idemKey,
			body:       createJSON,
			wantStatus: http.StatusUnauthorized,
			wantCode:   "unauthorized",
		},
		{
			name:       "wrong token",
			token:      strings.Repeat("b", 32),
			key:        idemKey,
			body:       createJSON,
			wantStatus: http.StatusUnauthorized,
			wantCode:   "unauthorized",
		},
		{
			name:       "missing idempotency key",
			token:      testutil.ValidToken(),
			key:        "",
			body:       createJSON,
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_failed",
		},
		{
			name:       "idempotency key too long",
			token:      testutil.ValidToken(),
			key:        strings.Repeat("k", 257),
			body:       createJSON,
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_failed",
		},
		{
			name:       "literal ip denied",
			token:      testutil.ValidToken(),
			key:        idemKey,
			body:       `{"type":"http_post","target":"http://127.0.0.1/hook","payload":{}}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_failed",
		},
		{
			name:       "unknown field",
			token:      testutil.ValidToken(),
			key:        idemKey,
			body:       `{"type":"http_post","target":"https://example.invalid/webhook","payload":{},"fence_token":"x"}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_failed",
		},
		{
			name:       "duplicate top-level member",
			token:      testutil.ValidToken(),
			key:        idemKey,
			body:       `{"type":"http_post","type":"http_post","target":"https://example.invalid/webhook","payload":{"n":1}}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_failed",
		},
		{
			name:       "duplicate nested payload member",
			token:      testutil.ValidToken(),
			key:        idemKey,
			body:       `{"type":"http_post","target":"https://example.invalid/webhook","payload":{"n":1,"n":2}}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_failed",
		},
		{
			name:       "invalid utf8 in json string",
			token:      testutil.ValidToken(),
			key:        idemKey,
			body:       "{\"type\":\"http_post\",\"target\":\"https://example.invalid/webhook\",\"payload\":{\"s\":\"\xff\"}}",
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_failed",
		},
		{
			name:  "too large body",
			token: testutil.ValidToken(),
			key:   idemKey,
			body: `{"type":"http_post","target":"https://example.invalid/webhook","payload":{"n":"` + strings.Repeat(
				"x",
				600,
			) + `"}}`,
			wantStatus: http.StatusRequestEntityTooLarge,
			wantCode:   "payload_too_large",
		},
		{
			name:  "too deep json",
			token: testutil.ValidToken(),
			key:   idemKey,
			body: `{"type":"http_post","target":"https://example.invalid/webhook","payload":` + strings.Repeat(
				`{"k":`,
				10,
			) + "1" + strings.Repeat(
				"}",
				10,
			) + `}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_failed",
		},
		{
			name:       "wrong type",
			token:      testutil.ValidToken(),
			key:        idemKey,
			body:       `{"type":"amqp","target":"https://example.invalid/webhook","payload":{}}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_failed",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			fx := newFixture(t)
			res := doReq(t, fx.h, http.MethodPost, "/v1/jobs", tc.token, tc.key, tc.body)
			got := decodeErr(t, res)
			if res.StatusCode != tc.wantStatus || got.Code != tc.wantCode {
				t.Fatalf("%s: status=%d body=%+v, want %d/%s", tc.name, res.StatusCode, got, tc.wantStatus, tc.wantCode)
			}

			if fx.pub.count() != 0 {
				t.Fatalf("%s: rejected request published n=%d", tc.name, fx.pub.count())
			}
		})
	}
}

func TestCreateJobMaxAttemptsValidation(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name       string
		body       string
		wantStatus int
		wantMax    int
	}{
		{
			name:       "omitted defaults to 5",
			body:       `{"type":"http_post","target":"https://example.invalid/webhook","payload":{"n":1}}`,
			wantStatus: http.StatusAccepted,
			wantMax:    domain.DefaultMaxAttempts,
		},
		{
			name:       "min 1 accepted",
			body:       `{"type":"http_post","target":"https://example.invalid/webhook","payload":{"n":1},"max_attempts":1}`,
			wantStatus: http.StatusAccepted,
			wantMax:    1,
		},
		{
			name:       "max 20 accepted",
			body:       `{"type":"http_post","target":"https://example.invalid/webhook","payload":{"n":1},"max_attempts":20}`,
			wantStatus: http.StatusAccepted,
			wantMax:    20,
		},
		{
			name:       "zero rejected",
			body:       `{"type":"http_post","target":"https://example.invalid/webhook","payload":{"n":1},"max_attempts":0}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "negative rejected",
			body:       `{"type":"http_post","target":"https://example.invalid/webhook","payload":{"n":1},"max_attempts":-1}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "21 rejected",
			body:       `{"type":"http_post","target":"https://example.invalid/webhook","payload":{"n":1},"max_attempts":21}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "null rejected",
			body:       `{"type":"http_post","target":"https://example.invalid/webhook","payload":{"n":1},"max_attempts":null}`,
			wantStatus: http.StatusBadRequest,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			fx := newFixture(t)
			res := doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, tc.body)

			if tc.wantStatus != http.StatusAccepted {
				got := decodeErr(t, res)
				if res.StatusCode != tc.wantStatus || got.Code != "validation_failed" {
					t.Fatalf("status=%d body=%+v", res.StatusCode, got)
				}

				if fx.pub.count() != 0 {
					t.Fatalf("rejected max_attempts published n=%d", fx.pub.count())
				}

				return
			}

			defer closeBody(t, res)
			if res.StatusCode != http.StatusAccepted {
				t.Fatalf("status=%d", res.StatusCode)
			}

			var id idBody
			if err := jsonv2.UnmarshalRead(res.Body, &id); err != nil {
				t.Fatal(err)
			}

			stored, err := fx.st.Get(t.Context(), id.ID)
			if err != nil {
				t.Fatal(err)
			}

			if stored.MaxAttempts != tc.wantMax {
				t.Fatalf("MaxAttempts = %d, want %d", stored.MaxAttempts, tc.wantMax)
			}
		})
	}
}

func TestCreateJobPendingRetryDoesNotRepublishJobs(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)

	first := doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, createJSON)
	defer closeBody(t, first)

	var body idBody

	err := jsonv2.UnmarshalRead(first.Body, &body)
	if err != nil {
		t.Fatal(err)
	}

	out := claimJob(t, fx, body.ID)
	_, err = fx.st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           body.ID,
		FenceToken:   out.FenceToken,
		Queue:        "jobs.delay.60s",
		Status:       domain.StatusQueued,
		DelaySeconds: 60,
		AttemptsDone: 1,
		Cycle:        out.Cycle,
	})
	if err != nil {
		t.Fatal(err)
	}

	before := fx.pub.count()
	second := doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, createJSON)
	defer closeBody(t, second)

	if second.StatusCode != http.StatusAccepted {
		t.Fatalf("retry status = %d", second.StatusCode)
	}

	if fx.pub.count() != before {
		t.Fatalf("pending retry published n=%d before=%d", fx.pub.count(), before)
	}

	existing, err := fx.st.ByProducerKey(t.Context(), idemKey)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if existing.Kind != dispatch.IntentRetry || existing.Queue != "jobs.delay.60s" {
		t.Fatalf("pending retry existing=%+v err=%v", existing, err)
	}
}

func TestCreateAndReplayWithoutCancel(t *testing.T) {
	t.Parallel()

	t.Run("enqueue detaches client cancel and sets write budget", func(t *testing.T) {
		t.Parallel()

		reqCtx, cancel := context.WithCancel(t.Context())
		pub := new(probePublisher)
		st := &cancelOnWriteStore{cancel: cancel}
		h := httpapi.New(httpapi.Options{
			Enqueue:     enqueue.NewService(st, pub),
			Token:       testutil.ValidToken(),
			WriteBudget: 4 * time.Second,
		})

		req := httptest.NewRequestWithContext(reqCtx, http.MethodPost, "/v1/jobs", strings.NewReader(createJSON))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+testutil.ValidToken())
		req.Header.Set("Idempotency-Key", idemKey)

		deadline := assertAcceptedAndPublished(t, h, req, pub)

		if rem := time.Until(deadline); rem <= 0 || rem > 5*time.Second {
			t.Fatalf("write deadline remaining = %s, want within (0, 5s]", rem)
		}
	})

	t.Run("replay detaches client cancel and sets write budget", func(t *testing.T) {
		t.Parallel()

		reqCtx, cancel := context.WithCancel(t.Context())
		pub := new(probePublisher)
		st := &cancelOnWriteStore{cancel: cancel, id: "aaaaaaaaaaaaaaaaaaaaaaaa"}
		h := httpapi.New(httpapi.Options{
			Replay:      replay.NewService(st, pub),
			Token:       testutil.ValidToken(),
			WriteBudget: 4 * time.Second,
		})

		req := httptest.NewRequestWithContext(
			reqCtx,
			http.MethodPost,
			"/v1/jobs/aaaaaaaaaaaaaaaaaaaaaaaa/replay",
			http.NoBody,
		)
		req.Header.Set("Authorization", "Bearer "+testutil.ValidToken())

		assertAcceptedAndPublished(t, h, req, pub)
	})
}

func TestGetAndListDead(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)
	id := createJob(t, fx, idemKey, createJSON)

	got := doReq(t, fx.h, http.MethodGet, "/v1/jobs/"+id, testutil.ValidToken(), "", "")
	defer closeBody(t, got)

	if got.StatusCode != http.StatusOK {
		t.Fatalf("get status = %d", got.StatusCode)
	}

	raw, err := io.ReadAll(got.Body)
	if err != nil {
		t.Fatal(err)
	}

	if bytes.Contains(raw, []byte("fence_token")) || bytes.Contains(raw, []byte("producer_idempotency_key")) ||
		bytes.Contains(raw, []byte("request_hash")) || bytes.Contains(raw, []byte("dispatch")) {
		t.Fatalf("leaked internals: %s", raw)
	}

	badStatus := doReq(t, fx.h, http.MethodGet, "/v1/jobs?status=queued", testutil.ValidToken(), "", "")
	decoded := decodeErr(t, badStatus)
	if badStatus.StatusCode != http.StatusBadRequest || decoded.Code != "validation_failed" {
		t.Fatalf("list filter status=%d body=%+v", badStatus.StatusCode, decoded)
	}

	list := doReq(t, fx.h, http.MethodGet, "/v1/jobs?status=dead", testutil.ValidToken(), "", "")
	defer closeBody(t, list)

	if list.StatusCode != http.StatusOK {
		t.Fatalf("list status = %d", list.StatusCode)
	}

	claimDead(t, fx, id)

	deadList := doReq(t, fx.h, http.MethodGet, "/v1/jobs?status=dead", testutil.ValidToken(), "", "")
	defer closeBody(t, deadList)

	rawList, err := io.ReadAll(deadList.Body)
	if err != nil {
		t.Fatal(err)
	}

	if deadList.StatusCode != http.StatusOK || !bytes.Contains(rawList, []byte(id)) {
		t.Fatalf("dead list status=%d body=%s", deadList.StatusCode, rawList)
	}

	if bytes.Contains(rawList, []byte("payload")) || bytes.Contains(rawList, []byte("fence_token")) {
		t.Fatalf("list leaked fields: %s", rawList)
	}
}

func TestGetJobNotFoundAndBadID(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)

	missing := doReq(t, fx.h, http.MethodGet, "/v1/jobs/aaaaaaaaaaaaaaaaaaaaaaaa", testutil.ValidToken(), "", "")
	got := decodeErr(t, missing)
	if missing.StatusCode != http.StatusNotFound || got.Code != "not_found" {
		t.Fatalf("missing status=%d body=%+v", missing.StatusCode, got)
	}

	bad := doReq(t, fx.h, http.MethodGet, "/v1/jobs/ZZZ", testutil.ValidToken(), "", "")
	got = decodeErr(t, bad)
	if bad.StatusCode != http.StatusBadRequest || got.Code != "validation_failed" {
		t.Fatalf("bad id status=%d body=%+v", bad.StatusCode, got)
	}
}

func TestReplayDeadAndConflict(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)
	id := createJob(t, fx, idemKey, createJSON)

	queued := doReq(t, fx.h, http.MethodPost, "/v1/jobs/"+id+"/replay", testutil.ValidToken(), "", "")
	got := decodeErr(t, queued)
	if queued.StatusCode != http.StatusConflict || got.Code != "conflict" {
		t.Fatalf("replay queued status=%d body=%+v", queued.StatusCode, got)
	}

	claimDead(t, fx, id)

	replayed := doReq(t, fx.h, http.MethodPost, "/v1/jobs/"+id+"/replay", testutil.ValidToken(), "", "")
	defer closeBody(t, replayed)

	if replayed.StatusCode != http.StatusAccepted {
		t.Fatalf("replay status = %d", replayed.StatusCode)
	}
}

func TestReplayErrorResponses(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name string
		id   string

		wantCode   string
		wantStatus int
	}{
		{name: "not_found_404", id: "aaaaaaaaaaaaaaaaaaaaaaaa", wantStatus: http.StatusNotFound, wantCode: "not_found"},
		{name: "invalid_id_400", id: "ZZZ", wantStatus: http.StatusBadRequest, wantCode: "validation_failed"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			fx := newFixture(t)
			res := doReq(t, fx.h, http.MethodPost, "/v1/jobs/"+tc.id+"/replay", testutil.ValidToken(), "", "")
			got := decodeErr(t, res)
			if res.StatusCode != tc.wantStatus || got.Code != tc.wantCode {
				t.Fatalf("replay %s status=%d body=%+v", tc.id, res.StatusCode, got)
			}
		})
	}
}

func TestReplayStoreError503(t *testing.T) {
	t.Parallel()

	h := httpapi.New(httpapi.Options{
		Replay:         replay.NewService(errReplayStore{err: errors.New("mongo")}, nil),
		Token:          testutil.ValidToken(),
		RateLimitRPM:   10,
		RateLimitBurst: 10,
	})

	res := doReq(t, h, http.MethodPost, "/v1/jobs/aaaaaaaaaaaaaaaaaaaaaaaa/replay", testutil.ValidToken(), "", "")
	got := decodeErr(t, res)
	if res.StatusCode != http.StatusServiceUnavailable || got.Code != "service_unavailable" {
		t.Fatalf("replay store err status=%d body=%+v", res.StatusCode, got)
	}
}

func TestReplayConfirmFail503(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)
	id := createAndClaimDead(t, fx, idemKey, createJSON)

	fx.pub.err = errors.New("nack")

	res := doReq(t, fx.h, http.MethodPost, "/v1/jobs/"+id+"/replay", testutil.ValidToken(), "", "")
	got := decodeErr(t, res)
	if res.StatusCode != http.StatusServiceUnavailable || got.Code != "service_unavailable" || got.ID != id {
		t.Fatalf("replay confirm fail status=%d body=%+v", res.StatusCode, got)
	}
}

func TestReplayCapConflict409(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)
	id := createAndClaimDead(t, fx, idemKey, createJSON)

	for range domain.ReplayCap {
		_, replayErr := fx.st.Replay(t.Context(), replay.Request{ID: id, By: "ops"})
		if replayErr != nil {
			t.Fatalf("Replay() err = %v", replayErr)
		}

		claimDead(t, fx, id)
	}

	res := doReq(t, fx.h, http.MethodPost, "/v1/jobs/"+id+"/replay", testutil.ValidToken(), "", "")
	got := decodeErr(t, res)
	if res.StatusCode != http.StatusConflict || got.Code != "conflict" {
		t.Fatalf("replay cap status=%d body=%+v (AT-UC05-03)", res.StatusCode, got)
	}
}

func TestGetJobIncludesReplayHistory(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)
	id := createAndClaimDead(t, fx, idemKey, createJSON)

	replayed := doReq(t, fx.h, http.MethodPost, "/v1/jobs/"+id+"/replay", testutil.ValidToken(), "", "")
	closeBody(t, replayed)
	if replayed.StatusCode != http.StatusAccepted {
		t.Fatalf("replay status = %d", replayed.StatusCode)
	}

	got := doReq(t, fx.h, http.MethodGet, "/v1/jobs/"+id, testutil.ValidToken(), "", "")
	defer closeBody(t, got)

	raw, err := io.ReadAll(got.Body)
	if err != nil {
		t.Fatal(err)
	}

	if got.StatusCode != http.StatusOK {
		t.Fatalf("get status = %d body=%s", got.StatusCode, raw)
	}

	if bytes.Contains(raw, []byte("fence_token")) || bytes.Contains(raw, []byte("dispatch")) {
		t.Fatalf("leaked internals: %s", raw)
	}

	var view struct {
		Status        string `json:"status"`
		ReplayHistory []struct {
			FromCycle int `json:"from_cycle"`
			ToCycle   int `json:"to_cycle"`
		} `json:"replay_history"`
		Cycle int `json:"cycle"`
	}

	err = jsonv2.Unmarshal(raw, &view)
	if err != nil {
		t.Fatal(err)
	}

	if view.Status != string(domain.StatusQueued) || view.Cycle != 1 {
		t.Fatalf("view = %+v", view)
	}

	if len(view.ReplayHistory) != 1 || view.ReplayHistory[0].FromCycle != 0 || view.ReplayHistory[0].ToCycle != 1 {
		t.Fatalf("replay_history = %+v", view.ReplayHistory)
	}
}

func TestHealthzUnauthenticated(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)

	res := doReq(t, fx.h, http.MethodGet, "/healthz", "", "", "")
	defer closeBody(t, res)

	if res.StatusCode != http.StatusOK {
		t.Fatalf("health status = %d", res.StatusCode)
	}

	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}

	if bytes.Contains(raw, []byte(testutil.ValidToken())) {
		t.Fatal("token leaked")
	}

	down := httpapi.New(httpapi.Options{
		Token:          testutil.ValidToken(),
		RateLimitRPM:   10,
		RateLimitBurst: 10,
	})
	res2 := doReq(t, down, http.MethodGet, "/healthz", "", "", "")
	defer closeBody(t, res2)

	if res2.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("missing checkers status = %d", res2.StatusCode)
	}
}

func TestHealthzPartialDown503(t *testing.T) {
	t.Parallel()

	h := httpapi.New(httpapi.Options{
		Token:          testutil.ValidToken(),
		RateLimitRPM:   10,
		RateLimitBurst: 10,
		Checks: []httpapi.Checker{
			staticCheck{name: "mongo"},
			staticCheck{name: "amqp", err: errors.New("broker down")},
		},
	})

	res := doReq(t, h, http.MethodGet, "/healthz", "", "", "")
	defer closeBody(t, res)

	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}

	if res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("partial down status = %d body=%s", res.StatusCode, raw)
	}

	var body struct {
		Checks map[string]string `json:"checks"`
		Status string            `json:"status"`
	}

	err = jsonv2.Unmarshal(raw, &body)
	if err != nil {
		t.Fatal(err)
	}

	if body.Status == "ok" || body.Checks["amqp"] != "down" || body.Checks["mongo"] != "up" {
		t.Fatalf("health = %+v (AT-UC11-02)", body)
	}
}

func TestHealthzProbeTimeoutCoalescingAndTTL(t *testing.T) {
	t.Parallel()

	clk := testutil.NewFrozenClock(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	mongoProbe := &blockingProbe{
		name:    "mongo",
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	h := httpapi.New(httpapi.Options{
		Now:   clk.Now,
		Token: testutil.ValidToken(),
		Checks: []httpapi.Checker{
			mongoProbe,
			staticCheck{name: "amqp"},
		},
	})

	var wg sync.WaitGroup
	statuses := make([]int, 2)

	wg.Go(func() {
		res := doReq(t, h, http.MethodGet, "/healthz", "", "", "")
		statuses[0] = res.StatusCode
		closeBody(t, res)
	})

	<-mongoProbe.started

	wg.Go(func() {
		res := doReq(t, h, http.MethodGet, "/healthz", "", "", "")
		statuses[1] = res.StatusCode
		closeBody(t, res)
	})

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	canceledReq := httptest.NewRequestWithContext(canceledCtx, http.MethodGet, "/healthz", http.NoBody)
	canceledRec := httptest.NewRecorder()
	h.ServeHTTP(canceledRec, canceledReq)
	if canceledRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("canceled follower status = %d, want 503", canceledRec.Code)
	}

	close(mongoProbe.release)
	wg.Wait()

	if statuses[0] != http.StatusOK || statuses[1] != http.StatusOK {
		t.Fatalf("coalesced statuses = %v, want [200 200]", statuses)
	}

	if gotCalls := mongoProbe.calls.Load(); gotCalls != 1 {
		t.Fatalf("coalesced probe calls = %d, want 1", gotCalls)
	}

	mongoProbe.mu.Lock()
	dl := mongoProbe.deadlns[0]
	mongoProbe.mu.Unlock()
	if rem := time.Until(dl); rem <= 0 || rem > 2*time.Second {
		t.Fatalf("probe deadline remaining = %s, want within (0, 2s]", rem)
	}

	resCached := doReq(t, h, http.MethodGet, "/healthz", "", "", "")
	closeBody(t, resCached)
	if resCached.StatusCode != http.StatusOK || mongoProbe.calls.Load() != 1 {
		t.Fatalf("TTL cache status=%d calls=%d", resCached.StatusCode, mongoProbe.calls.Load())
	}

	clk.Add(time.Second)
	resRefresh := doReq(t, h, http.MethodGet, "/healthz", "", "", "")
	closeBody(t, resRefresh)
	if resRefresh.StatusCode != http.StatusOK || mongoProbe.calls.Load() != 2 {
		t.Fatalf("refreshed status=%d calls=%d, want 200/2", resRefresh.StatusCode, mongoProbe.calls.Load())
	}
}

func TestCreateJobPayloadTooLargeUnderBodyCap(t *testing.T) {
	t.Parallel()

	clk := testutil.NewFrozenClock(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	st := persistmem.New(clk.Now, 30*time.Second)

	rel := dispatch.NewRelay(st, new(recBroker), dispatch.Config{
		Interval: time.Hour,
		Healing:  30 * time.Second,
		Limit:    8,
	}, nil)

	h := httpapi.New(httpapi.Options{
		Now:             clk.Now,
		Enqueue:         enqueue.NewService(st, rel),
		Query:           query.NewService(st),
		Token:           testutil.ValidToken(),
		MaxRequestBytes: 4096,
		MaxPayloadBytes: 32,
		JSONMaxDepth:    8,
		RateLimitRPM:    1000,
		RateLimitBurst:  100,
	})

	body := `{"type":"http_post","target":"https://example.invalid/webhook","payload":{"n":"` +
		strings.Repeat("x", 40) + `"}}`
	res := doReq(t, h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, body)
	got := decodeErr(t, res)
	if res.StatusCode != http.StatusRequestEntityTooLarge || got.Code != "payload_too_large" {
		t.Fatalf("payload cap status=%d body=%+v", res.StatusCode, got)
	}
}

func TestCreateJobBodyTooLarge413(t *testing.T) {
	t.Parallel()

	clk := testutil.NewFrozenClock(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	st := persistmem.New(clk.Now, 30*time.Second)

	rel := dispatch.NewRelay(st, new(recBroker), dispatch.Config{
		Interval: time.Hour,
		Healing:  30 * time.Second,
		Limit:    8,
	}, nil)

	h := httpapi.New(httpapi.Options{
		Now:             clk.Now,
		Enqueue:         enqueue.NewService(st, rel),
		Token:           testutil.ValidToken(),
		MaxRequestBytes: len(createJSON),
		MaxPayloadBytes: 256,
		JSONMaxDepth:    8,
		RateLimitRPM:    1000,
		RateLimitBurst:  100,
	})

	exact := doReq(t, h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), "exact-body", createJSON)
	closeBody(t, exact)
	if exact.StatusCode != http.StatusAccepted {
		t.Fatalf("exact body cap status=%d, want 202", exact.StatusCode)
	}

	over := doReq(t, h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), "over-body", createJSON+" ")
	got := decodeErr(t, over)
	if over.StatusCode != http.StatusRequestEntityTooLarge || got.Code != "payload_too_large" {
		t.Fatalf("body cap status=%d body=%+v (AT-UC10-03)", over.StatusCode, got)
	}

	chunkedReq := httptest.NewRequestWithContext(
		t.Context(),
		http.MethodPost,
		"/v1/jobs",
		io.NopCloser(strings.NewReader(createJSON+" ")),
	)
	chunkedReq.ContentLength = -1
	chunkedReq.Header.Set("Authorization", "Bearer "+testutil.ValidToken())
	chunkedReq.Header.Set("Idempotency-Key", "chunked-over")
	chunkedReq.Header.Set("Content-Type", "application/json")
	chunkedRec := httptest.NewRecorder()
	h.ServeHTTP(chunkedRec, chunkedReq)
	chunkedGot := decodeErr(t, chunkedRec.Result())
	if chunkedRec.Code != http.StatusRequestEntityTooLarge || chunkedGot.Code != "payload_too_large" {
		t.Fatalf("chunked over cap status=%d body=%+v", chunkedRec.Code, chunkedGot)
	}

	lyingReq := httptest.NewRequestWithContext(
		t.Context(),
		http.MethodPost,
		"/v1/jobs",
		io.NopCloser(strings.NewReader(createJSON+" ")),
	)
	lyingReq.ContentLength = 10
	lyingReq.Header.Set("Authorization", "Bearer "+testutil.ValidToken())
	lyingReq.Header.Set("Idempotency-Key", "lying-len")
	lyingReq.Header.Set("Content-Type", "application/json")
	lyingRec := httptest.NewRecorder()
	h.ServeHTTP(lyingRec, lyingReq)
	lyingGot := decodeErr(t, lyingRec.Result())
	if lyingRec.Code != http.StatusRequestEntityTooLarge || lyingGot.Code != "payload_too_large" {
		t.Fatalf("lying Content-Length over cap status=%d body=%+v", lyingRec.Code, lyingGot)
	}
}

func TestReadCappedBoundedPreallocAndGrowth(t *testing.T) {
	t.Parallel()

	const (
		limit       = 512 << 10
		maxPrealloc = 64 << 10
	)

	short := strings.Repeat("a", 16)
	got, err := httpapi.ReadCapped(strings.NewReader(short), limit, limit)
	if err != nil {
		t.Fatalf("lying-large ReadCapped() err = %v", err)
	}
	if string(got) != short {
		t.Fatalf("lying-large ReadCapped() len = %d, want %d", len(got), len(short))
	}
	if cap(got) > maxPrealloc {
		t.Fatalf("lying-large ReadCapped() cap = %d, want <= %d", cap(got), maxPrealloc)
	}

	modest := strings.Repeat("b", 30)
	got, err = httpapi.ReadCapped(strings.NewReader(modest), limit, 10)
	if err != nil {
		t.Fatalf("lying-small ReadCapped() err = %v", err)
	}
	if string(got) != modest {
		t.Fatalf("lying-small ReadCapped() len = %d, want %d", len(got), len(modest))
	}
	if cap(got) > 1024 {
		t.Fatalf("lying-small ReadCapped() cap = %d, want <= 1024 (geometric growth)", cap(got))
	}

	if _, err = httpapi.ReadCapped(strings.NewReader(strings.Repeat("x", limit+1)), limit, limit); err == nil {
		t.Fatal("over-limit body accepted, want error")
	}
}

func TestAuthEdgeCases(t *testing.T) {
	t.Parallel()

	emptyTokenHandler := httpapi.New(httpapi.Options{Token: ""})
	res := doReq(t, emptyTokenHandler, http.MethodGet, "/v1/jobs?status=dead", testutil.ValidToken(), "", "")
	got := decodeErr(t, res)
	if res.StatusCode != http.StatusUnauthorized || got.Code != "unauthorized" {
		t.Fatalf("empty server token status=%d body=%+v", res.StatusCode, got)
	}

	fx := newFixture(t)
	for _, header := range [...]string{"Bearer ", "Basic " + testutil.ValidToken(), testutil.ValidToken()} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/jobs?status=dead", http.NoBody)
		req.Header.Set("Authorization", header)
		rec := httptest.NewRecorder()
		fx.h.ServeHTTP(rec, req)
		gotErr := decodeErr(t, rec.Result())
		if rec.Code != http.StatusUnauthorized || gotErr.Code != "unauthorized" {
			t.Fatalf("Authorization %q status=%d body=%+v", header, rec.Code, gotErr)
		}
	}
}

func TestRateLimitBeforeAuth(t *testing.T) {
	t.Parallel()

	clk := testutil.NewFrozenClock(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	h := httpapi.New(httpapi.Options{
		Now:            clk.Now,
		Token:          testutil.ValidToken(),
		RateLimitRPM:   1,
		RateLimitBurst: 1,
		TrustXFFHops:   0,
	})

	first := doReq(t, h, http.MethodPost, "/v1/jobs", "", idemKey, createJSON)
	got := decodeErr(t, first)
	if first.StatusCode != http.StatusUnauthorized {
		t.Fatalf("first = %d %+v", first.StatusCode, got)
	}

	second := doReq(t, h, http.MethodPost, "/v1/jobs", "", idemKey, createJSON)
	got = decodeErr(t, second)
	if second.StatusCode != http.StatusTooManyRequests || got.Code != "rate_limited" {
		t.Fatalf("second = %d %+v", second.StatusCode, got)
	}
}

func TestXFFIgnoredWhenHopsZero(t *testing.T) {
	t.Parallel()

	clk := testutil.NewFrozenClock(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	h := httpapi.New(httpapi.Options{
		Now:            clk.Now,
		Token:          testutil.ValidToken(),
		RateLimitRPM:   1,
		RateLimitBurst: 1,
		TrustXFFHops:   0,
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/jobs", strings.NewReader(createJSON))
	req.Header.Set("X-Forwarded-For", "203.0.113.9")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	closeBody(t, rec.Result())

	req2 := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/jobs", strings.NewReader(createJSON))
	req2.Header.Set("X-Forwarded-For", "198.51.100.8")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	res := rec2.Result()
	got := decodeErr(t, res)
	if res.StatusCode != http.StatusTooManyRequests || got.Code != "rate_limited" {
		t.Fatalf("xff spoof status=%d body=%+v", res.StatusCode, got)
	}
}

func TestBearerSchemeCaseInsensitive(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/jobs", strings.NewReader(createJSON))
	req.Header.Set("Authorization", "bearer "+testutil.ValidToken())
	req.Header.Set("Idempotency-Key", idemKey)
	rec := httptest.NewRecorder()
	fx.h.ServeHTTP(rec, req)
	res := rec.Result()
	defer closeBody(t, res)

	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d", res.StatusCode)
	}
}

func TestXFFMultipleHeaderLinesCoalescedWhenTrusted(t *testing.T) {
	t.Parallel()

	clk := testutil.NewFrozenClock(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	h := httpapi.New(httpapi.Options{
		Now:            clk.Now,
		Token:          testutil.ValidToken(),
		RateLimitRPM:   1,
		RateLimitBurst: 1,
		TrustXFFHops:   1,
	})

	req1 := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/jobs", strings.NewReader(createJSON))
	req1.Header.Add("X-Forwarded-For", "203.0.113.10")
	req1.Header.Add("X-Forwarded-For", "198.51.100.42")
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, req1)
	res1 := rec1.Result()
	got1 := decodeErr(t, res1)
	if res1.StatusCode != http.StatusUnauthorized || got1.Code != "unauthorized" {
		t.Fatalf("first status=%d body=%+v", res1.StatusCode, got1)
	}

	req2 := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/jobs", strings.NewReader(createJSON))
	req2.Header.Add("X-Forwarded-For", "")
	req2.Header.Add("X-Forwarded-For", "203.0.113.99, 198.51.100.42")
	req2.Header.Add("X-Forwarded-For", "   ")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	res2 := rec2.Result()
	got2 := decodeErr(t, res2)
	if res2.StatusCode != http.StatusTooManyRequests || got2.Code != "rate_limited" {
		t.Fatalf(
			"multi-header xff spoof with empty lines bypassed rate limit: status=%d body=%+v",
			res2.StatusCode,
			got2,
		)
	}

	req3 := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/jobs", strings.NewReader(createJSON))
	req3.RemoteAddr = "198.51.100.42:54321"
	req3.Header.Set("X-Forwarded-For", "203.0.113.77, malformed-hop")
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, req3)
	res3 := rec3.Result()
	got3 := decodeErr(t, res3)
	if res3.StatusCode != http.StatusTooManyRequests || got3.Code != "rate_limited" {
		t.Fatalf("malformed xff hop did not fall back to RemoteAddr: status=%d body=%+v", res3.StatusCode, got3)
	}
}

func TestDuplicateAuthAndIdempotencyHeadersRejected(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)

	dupAuth := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/jobs", strings.NewReader(createJSON))
	dupAuth.Header.Add("Authorization", "Bearer "+testutil.ValidToken())
	dupAuth.Header.Add("Authorization", "Bearer "+testutil.ValidToken())
	dupAuth.Header.Set("Idempotency-Key", idemKey)
	recAuth := httptest.NewRecorder()
	fx.h.ServeHTTP(recAuth, dupAuth)
	resAuth := recAuth.Result()
	gotAuth := decodeErr(t, resAuth)
	if resAuth.StatusCode != http.StatusUnauthorized || gotAuth.Code != "unauthorized" {
		t.Fatalf("duplicate Authorization status=%d body=%+v", resAuth.StatusCode, gotAuth)
	}

	dupKey := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/jobs", strings.NewReader(createJSON))
	dupKey.Header.Set("Authorization", "Bearer "+testutil.ValidToken())
	dupKey.Header.Add("Idempotency-Key", "key-1")
	dupKey.Header.Add("Idempotency-Key", "key-2")
	recKey := httptest.NewRecorder()
	fx.h.ServeHTTP(recKey, dupKey)
	resKey := recKey.Result()
	gotKey := decodeErr(t, resKey)
	if resKey.StatusCode != http.StatusBadRequest || gotKey.Code != "validation_failed" {
		t.Fatalf("duplicate Idempotency-Key status=%d body=%+v", resKey.StatusCode, gotKey)
	}
}

func TestCreateJobStoreInsertErrorATUC0102(t *testing.T) {
	t.Parallel()

	pub := new(probePublisher)
	h := httpapi.New(httpapi.Options{
		Token:   testutil.ValidToken(),
		Enqueue: enqueue.NewService(failingStore{err: errors.New("mongo write failed")}, pub),
	})

	res := doReq(t, h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, createJSON)
	got := decodeErr(t, res)
	if res.StatusCode != http.StatusServiceUnavailable || got.Code != "service_unavailable" || got.ID != "" {
		t.Fatalf("AT-UC01-02 status=%d body=%+v, want 503 service_unavailable without id", res.StatusCode, got)
	}

	pub.mu.Lock()
	seen := pub.seen
	pub.mu.Unlock()
	if seen != 0 {
		t.Fatalf("AT-UC01-02 published %d intents on Insert failure, want 0", seen)
	}
}

func (s failingStore) Insert(_ context.Context, _ enqueue.Record) error { return s.err }
func (s failingStore) ByProducerKey(_ context.Context, _ string) (enqueue.Existing, error) {
	return enqueue.Existing{}, s.err
}

func TestCreateJobConcurrentDuplicateKeyATIDEM06(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)

	const workers = 16

	var wg sync.WaitGroup

	ids := make([]string, workers)
	statuses := make([]int, workers)

	for i := range workers {
		wg.Go(func() {
			res := doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, createJSON)
			statuses[i] = res.StatusCode

			var body idBody
			err := jsonv2.UnmarshalRead(res.Body, &body)
			closeBody(t, res)
			if err != nil {
				t.Errorf("worker %d decode err = %v", i, err)

				return
			}

			ids[i] = body.ID
		})
	}

	wg.Wait()

	for i := range workers {
		if statuses[i] != http.StatusAccepted || ids[i] == "" || ids[i] != ids[0] {
			t.Fatalf("worker %d status=%d id=%q want 202/%q (AT-IDEM-06)", i, statuses[i], ids[i], ids[0])
		}
	}
}

func TestGetJobIncludesAttemptsATGET01(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)
	id := createJob(t, fx, idemKey, createJSON)

	out := claimJob(t, fx, id)
	_, err := fx.st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		Attempts: []domain.Attempt{{
			At:           fx.clk.Now(),
			Error:        "upstream 503",
			Outcome:      domain.OutcomeFailure,
			FailureClass: domain.ClassRetryable,
			Cycle:        0,
			Number:       1,
			DurationMS:   12,
			StatusCode:   http.StatusServiceUnavailable,
		}},
		ID:           id,
		FenceToken:   out.FenceToken,
		Queue:        "jobs.delay.1s",
		Status:       domain.StatusQueued,
		DelaySeconds: 1,
		AttemptsDone: 1,
		Cycle:        out.Cycle,
	})
	if err != nil {
		t.Fatal(err)
	}

	fx.clk.Add(2 * time.Second)
	out = claimJob(t, fx, id)
	_, err = fx.st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		Attempts: []domain.Attempt{{
			At:         fx.clk.Now(),
			Outcome:    domain.OutcomeSuccess,
			Cycle:      0,
			Number:     2,
			DurationMS: 7,
			StatusCode: http.StatusOK,
		}},
		ID:           id,
		FenceToken:   out.FenceToken,
		Status:       domain.StatusSucceeded,
		AttemptsDone: 2,
		Cycle:        out.Cycle,
	})
	if err != nil {
		t.Fatal(err)
	}

	res := doReq(t, fx.h, http.MethodGet, "/v1/jobs/"+id, testutil.ValidToken(), "", "")
	defer closeBody(t, res)

	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}

	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET status=%d body=%s", res.StatusCode, raw)
	}

	var view struct {
		Status   string `json:"status"`
		Attempts []struct {
			Outcome      string `json:"outcome"`
			FailureClass string `json:"failure_class"`
			Error        string `json:"error"`
			Cycle        int    `json:"cycle"`
			Attempt      int    `json:"attempt"`
			DurationMS   int    `json:"duration_ms"`
			StatusCode   int    `json:"status_code"`
		} `json:"attempts"`
		AttemptsDone int `json:"attempts_done"`
	}

	if err = jsonv2.Unmarshal(raw, &view); err != nil {
		t.Fatal(err)
	}

	if view.Status != string(domain.StatusSucceeded) || view.AttemptsDone != 2 || len(view.Attempts) != 2 {
		t.Fatalf("AT-GET-01 view = %+v", view)
	}

	if view.Attempts[0].Outcome != "failure" || view.Attempts[0].FailureClass != "retryable" ||
		view.Attempts[0].StatusCode != http.StatusServiceUnavailable || view.Attempts[0].Attempt != 1 {
		t.Fatalf("attempt[0] = %+v", view.Attempts[0])
	}

	if view.Attempts[1].Outcome != "success" || view.Attempts[1].StatusCode != http.StatusOK ||
		view.Attempts[1].Attempt != 2 {
		t.Fatalf("attempt[1] = %+v", view.Attempts[1])
	}
}

func TestRouterUnknownRouteAndMethodReturnJSON(t *testing.T) {
	t.Parallel()

	fx := newFixture(t)

	missing := doReq(t, fx.h, http.MethodGet, "/v1/does-not-exist", testutil.ValidToken(), "", "")
	gotMissing := decodeErr(t, missing)
	if missing.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown route status = %d, want 404", missing.StatusCode)
	}

	if gotMissing.Code != "not_found" {
		t.Fatalf("unknown route code = %q, want not_found", gotMissing.Code)
	}

	wrongMethod := doReq(t, fx.h, http.MethodDelete, "/v1/jobs", testutil.ValidToken(), "", "")
	gotWrong := decodeErr(t, wrongMethod)
	if wrongMethod.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("wrong method status = %d, want 405", wrongMethod.StatusCode)
	}

	if gotWrong.Code != "validation_failed" {
		t.Fatalf("wrong method code = %q, want validation_failed", gotWrong.Code)
	}
}

func assertAcceptedAndPublished(t *testing.T, h http.Handler, req *http.Request, pub *probePublisher) time.Time {
	t.Helper()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	res := rec.Result()
	defer closeBody(t, res)

	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", res.StatusCode)
	}

	pub.mu.Lock()
	defer pub.mu.Unlock()

	if pub.seen != 1 || pub.ctxErr != nil || !pub.hasDeadline {
		t.Fatalf("pub seen=%d ctxErr=%v hasDeadline=%v", pub.seen, pub.ctxErr, pub.hasDeadline)
	}

	return pub.deadline
}

func closeBody(t *testing.T, res *http.Response) {
	t.Helper()

	if res == nil || res.Body == nil {
		return
	}

	err := res.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
}
