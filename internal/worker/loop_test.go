package worker_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"go.uber.org/goleak"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/persist"
	"github.com/flexer2006/hopper/internal/query"
	"github.com/flexer2006/hopper/internal/testutil"
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
	"github.com/flexer2006/hopper/internal/worker"
)

type memDelivery struct {
	ackErr, nackErr error
	onAck           func()
	body            []byte
	acked, nacked   atomic.Bool
	requeue         atomic.Bool
}

type stubHTTP struct {
	err  error
	code int
	n    atomic.Int32
}

type seqHTTP struct {
	codes []int
	n     atomic.Int32
}

type blockCtxHTTP struct {
	started chan struct{}
	release chan struct{}
	ctxErr  atomic.Pointer[error]
}

type recordKeyHTTP struct {
	keys []string
	mu   sync.Mutex
}

type stubAux struct {
	err    error
	bodies [][]byte
	mu     sync.Mutex
}

type recOutbox struct {
	err     error
	intents []dispatch.Intent
	mu      sync.Mutex
}

type capJobs struct{}

type skipJobs struct{ err error }

type failCommit struct{ *persistmem.Store }

type chanSource struct{ ch chan worker.Delivery }

type seqSource struct {
	err   error
	items []worker.Delivery
	idx   int
	mu    sync.Mutex
}

type ackExpect struct {
	status     domain.Status
	intentKind string
	queue      string
	attempts   int
}

const (
	testJobID        = "aaaaaaaaaaaaaaaaaaaaaaaa"
	testHash         = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	testTarget       = "https://example.com/hook"
	testKey          = "idem-1"
	testLeaseTimeout = 30 * time.Second
	maxErrorRunes    = 1024
)

var (
	_ deliver.HTTP            = (*stubHTTP)(nil)
	_ deliver.HTTP            = (*seqHTTP)(nil)
	_ deliver.HTTP            = (*recordKeyHTTP)(nil)
	_ worker.AuxiliaryDLQ     = (*stubAux)(nil)
	_ deliver.OutboxPublisher = (*recOutbox)(nil)
	_ worker.Delivery         = (*memDelivery)(nil)
	_ worker.Source           = (*chanSource)(nil)
	_ worker.Source           = (*seqSource)(nil)
	_ deliver.Jobs            = capJobs{}
	_ deliver.Jobs            = skipJobs{}
	_ deliver.Jobs            = (*failCommit)(nil)
	_ dispatch.Jobs           = (*persistmem.Store)(nil)
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func (d *memDelivery) Body() []byte { return d.body }

func (d *memDelivery) Ack() error {
	if d.onAck != nil {
		d.onAck()
	}

	if d.ackErr != nil {
		return d.ackErr
	}

	d.acked.Store(true)

	return nil
}

func (d *memDelivery) Nack(requeue bool) error {
	if d.nackErr != nil {
		return d.nackErr
	}

	d.nacked.Store(true)
	d.requeue.Store(requeue)

	return nil
}

func (h *stubHTTP) Post(_ context.Context, _ deliver.HTTPRequest) (deliver.HTTPResult, error) {
	h.n.Add(1)
	if h.err != nil {
		return deliver.HTTPResult{}, h.err
	}

	return deliver.HTTPResult{StatusCode: h.code}, nil
}

func (s *seqHTTP) Post(_ context.Context, _ deliver.HTTPRequest) (deliver.HTTPResult, error) {
	i := min(int(s.n.Add(1)-1), len(s.codes)-1)

	return deliver.HTTPResult{StatusCode: s.codes[i]}, nil
}

func (r *recordKeyHTTP) Post(_ context.Context, req deliver.HTTPRequest) (deliver.HTTPResult, error) {
	r.mu.Lock()
	r.keys = append(r.keys, domain.IdempotencyKey(req.JobID, req.Cycle, req.Attempt))
	r.mu.Unlock()

	return deliver.HTTPResult{StatusCode: http.StatusOK}, nil
}

func (r *recordKeyHTTP) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return slices.Clone(r.keys)
}

func (a *stubAux) Record(marshal func() ([]byte, error)) error {
	if a.err != nil {
		return a.err
	}

	body, err := marshal()
	if err != nil {
		return err
	}

	a.mu.Lock()
	a.bodies = append(a.bodies, body)
	a.mu.Unlock()

	return nil
}

func (a *stubAux) PublishGhostDLQ(_ context.Context, jobID string) error {
	return a.Record(func() ([]byte, error) { return broker.MarshalGhostDLQ(jobID) })
}

func (a *stubAux) PublishMalformedDLQ(_ context.Context, raw []byte) error {
	return a.Record(func() ([]byte, error) { return broker.MarshalMalformedDLQ(raw) })
}

func (a *stubAux) snapshot() [][]byte {
	a.mu.Lock()
	defer a.mu.Unlock()

	return slices.Clone(a.bodies)
}

func (r *recOutbox) Publish(_ context.Context, in dispatch.Intent) error {
	r.mu.Lock()
	r.intents = append(r.intents, in)
	err := r.err
	r.mu.Unlock()

	return err
}

func (r *recOutbox) snapshot() []dispatch.Intent {
	r.mu.Lock()
	defer r.mu.Unlock()

	return slices.Clone(r.intents)
}

func (capJobs) Claim(_ context.Context, _ deliver.ClaimIn) (deliver.ClaimOut, error) {
	return deliver.ClaimOut{
		CapIntent: new(dispatch.Intent{
			ID:         testJobID,
			Queue:      domain.QueueDLQ,
			Kind:       dispatch.IntentDLQ,
			Reason:     "attempts_exhausted",
			Generation: 2,
		}),
	}, domain.ErrDeliveryCap
}

func (capJobs) CommitOutcome(_ context.Context, _ deliver.OutcomeIn) (dispatch.Intent, error) {
	return dispatch.Intent{}, errors.New("must not commit")
}

func (s skipJobs) Claim(_ context.Context, _ deliver.ClaimIn) (deliver.ClaimOut, error) {
	return deliver.ClaimOut{}, s.err
}

func (skipJobs) CommitOutcome(_ context.Context, _ deliver.OutcomeIn) (dispatch.Intent, error) {
	return dispatch.Intent{}, errors.New("must not commit")
}

func (f *failCommit) CommitOutcome(_ context.Context, _ deliver.OutcomeIn) (dispatch.Intent, error) {
	return dispatch.Intent{}, errors.New("mongo down")
}

func (s *chanSource) Next(ctx context.Context) (worker.Delivery, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case d := <-s.ch:
		return d, nil
	}
}

func (s *seqSource) Next(ctx context.Context) (worker.Delivery, error) {
	s.mu.Lock()
	if s.idx < len(s.items) {
		item := s.items[s.idx]
		s.idx++
		s.mu.Unlock()

		return item, nil
	}

	err := s.err
	s.mu.Unlock()

	if err != nil {
		return nil, err
	}

	<-ctx.Done()

	return nil, ctx.Err()
}

func newClock() *testutil.FrozenClock {
	return testutil.NewFrozenClock(testutil.BaseTime())
}

func newStore(clk *testutil.FrozenClock) *persistmem.Store {
	return persistmem.New(clk.Now, testLeaseTimeout)
}

func defaultRecord(maxAttempts int) enqueue.Record {
	return enqueue.Record{
		Payload:     []byte(`{"n":1}`),
		ID:          testJobID,
		Target:      testTarget,
		ProducerKey: testKey,
		RequestHash: testHash,
		Type:        domain.TypeHTTPPost,
		MaxAttempts: maxAttempts,
	}
}

func mustInsertRecord(tb testing.TB, st *persistmem.Store, rec enqueue.Record) {
	tb.Helper()

	if err := st.Insert(tb.Context(), rec); err != nil {
		tb.Fatalf("Insert(%q): %v", rec.ID, err)
	}
}

func mustInsert(tb testing.TB, st *persistmem.Store, maxAttempts int) {
	tb.Helper()

	mustInsertRecord(tb, st, defaultRecord(maxAttempts))
}

func marshalJobBody(tb testing.TB, id string) []byte {
	tb.Helper()

	body, err := broker.MarshalEnqueue(id)
	if err != nil {
		tb.Fatalf("MarshalEnqueue(%q): %v", id, err)
	}

	return body
}

func jobBody(tb testing.TB) []byte {
	tb.Helper()

	return marshalJobBody(tb, testJobID)
}

func newWorker(
	tb testing.TB,
	jobs deliver.Jobs,
	client deliver.HTTP,
	aux worker.AuxiliaryDLQ,
	pub deliver.OutboxPublisher,
	clk *testutil.FrozenClock,
	id string,
) *worker.Worker {
	tb.Helper()

	return worker.New(jobs, client, pub, aux, nil, worker.Config{
		Now:          clk.Now,
		ParseEnqueue: broker.ParseEnqueue,
		WorkerID:     id,
	})
}

func getJob(tb testing.TB, st *persistmem.Store) query.Job {
	tb.Helper()

	got, err := st.Get(tb.Context(), testJobID)
	if err != nil {
		tb.Fatalf("Get(%q): %v", testJobID, err)
	}

	return got
}

func mustRecoverLease(tb testing.TB, st *persistmem.Store, id string) {
	tb.Helper()

	ok, err := st.RecoverExpiredLease(tb.Context(), id)
	if err != nil {
		tb.Fatalf("RecoverExpiredLease(%q): %v", id, err)
	}
	if !ok {
		tb.Fatalf("RecoverExpiredLease(%q) = false, want true", id)
	}
}

func retryAckExpect(queue string, attempts int) ackExpect {
	return ackExpect{
		status:     domain.StatusQueued,
		intentKind: dispatch.IntentRetry,
		queue:      queue,
		attempts:   attempts,
	}
}

func deadAckExpect(attempts int) ackExpect {
	return ackExpect{
		status:     domain.StatusDead,
		intentKind: dispatch.IntentDLQ,
		queue:      domain.QueueDLQ,
		attempts:   attempts,
	}
}

func intEqual[T ~int | ~int32 | ~int64 | ~uint | ~uint32 | ~uint64](got T, want int) bool {
	return int64(got) == int64(want)
}

func assertMalformedDLQ(t *testing.T, dlqBody, origBody []byte) {
	t.Helper()

	parsed, err := broker.ParseDLQ(dlqBody)
	if err != nil {
		t.Fatalf("ParseDLQ(): %v", err)
	}

	sum := sha256.Sum256(origBody)
	wantSHA := hex.EncodeToString(sum[:])

	if parsed.Reason != "malformed_message" || parsed.JobID != "" ||
		parsed.BodySHA256 != wantSHA || parsed.BodySize == nil || !intEqual(*parsed.BodySize, len(origBody)) {
		t.Fatalf("malformed dlq = %+v, want reason=malformed_message job_id=\"\" sha256=%s size=%d",
			parsed, wantSHA, len(origBody))
	}
}

func assertPersistedAtAck(t *testing.T, st *persistmem.Store, want ackExpect) func() {
	t.Helper()

	return func() {
		snap := getJob(t, st)
		if snap.Status != want.status || snap.AttemptsDone != want.attempts {
			t.Errorf("inside Ack() status=%s attempts=%d, want %s/%d (INV-01)",
				snap.Status, snap.AttemptsDone, want.status, want.attempts)
		}

		pending, err := st.ListPending(t.Context(), 8)
		if err != nil {
			t.Errorf("inside Ack() ListPending(): %v (INV-01)", err)

			return
		}

		if want.intentKind == "" {
			if len(pending) != 0 {
				t.Errorf("inside Ack() pending=%+v, want empty (INV-01)", pending)
			}

			return
		}

		if len(pending) != 1 || pending[0].Kind != want.intentKind || pending[0].Queue != want.queue {
			t.Errorf("inside Ack() pending=%+v, want kind=%s queue=%s (INV-01)",
				pending, want.intentKind, want.queue)
		}
	}
}

func runSingleProcess(
	t *testing.T,
	maxAttempts int,
	client deliver.HTTP,
	pub deliver.OutboxPublisher,
	want ackExpect,
) *persistmem.Store {
	t.Helper()

	clk := newClock()
	st := newStore(clk)
	mustInsert(t, st, maxAttempts)

	deliv := new(memDelivery{
		body:  jobBody(t),
		onAck: assertPersistedAtAck(t, st, want),
	})

	wkr := newWorker(t, st, client, nil, pub, clk, "w1")
	if err := wkr.Process(t.Context(), deliv); err != nil {
		t.Fatalf("Process(): %v", err)
	}
	if !deliv.acked.Load() {
		t.Fatal("expected delivery ack")
	}

	return st
}

func processToAuxDLQ(t *testing.T, raw []byte) []byte {
	t.Helper()

	clk := newClock()
	aux := new(stubAux{})
	httpStub := new(stubHTTP{code: http.StatusOK})
	wkr := newWorker(t, newStore(clk), httpStub, aux, new(recOutbox{}), clk, "w1")

	deliv := new(memDelivery{body: raw})
	if err := wkr.Process(t.Context(), deliv); err != nil {
		t.Fatalf("Process(): %v", err)
	}

	bodies := aux.snapshot()
	if !deliv.acked.Load() || httpStub.n.Load() != 0 || len(bodies) != 1 {
		t.Fatalf("body=%q acked=%v posts=%d dlq=%d, want true/0/1",
			raw, deliv.acked.Load(), httpStub.n.Load(), len(bodies))
	}

	return bodies[0]
}

func assertAuxFailureLeavesUnacked(t *testing.T, body []byte) {
	t.Helper()

	clk := newClock()
	aux := new(stubAux{err: errors.New("nack")})
	httpStub := new(stubHTTP{code: http.StatusOK})
	wkr := newWorker(t, newStore(clk), httpStub, aux, new(recOutbox{}), clk, "w1")
	deliv := new(memDelivery{body: body})

	if err := wkr.Process(t.Context(), deliv); err == nil {
		t.Fatal("Process() err = nil, want aux error")
	}
	if deliv.acked.Load() || httpStub.n.Load() != 0 {
		t.Fatalf("acked=%v posts=%d, want false/0", deliv.acked.Load(), httpStub.n.Load())
	}
}

func assertCommitFailNoAck(
	t *testing.T,
	st *persistmem.Store,
	clk *testutil.FrozenClock,
	client deliver.HTTP,
	deliv *memDelivery,
) {
	t.Helper()

	wkr := newWorker(t, new(failCommit{Store: st}), client, nil, new(recOutbox{}), clk, "w1")

	if err := wkr.Process(t.Context(), deliv); err == nil {
		t.Fatal("Process() err = nil, want commit failure")
	}
	if deliv.acked.Load() {
		t.Fatal("delivery acked despite commit failure")
	}
}

func runCommitFailThenRecover(t *testing.T, client deliver.HTTP, beforeRecover func()) {
	t.Helper()

	clk := newClock()
	st := persistmem.New(clk.Now, time.Millisecond)
	mustInsert(t, st, 5)

	assertCommitFailNoAck(t, st, clk, client, new(memDelivery{body: jobBody(t)}))
	if beforeRecover != nil {
		beforeRecover()
	}

	clk.Add(2 * time.Millisecond)
	mustRecoverLease(t, st, testJobID)

	second := new(memDelivery{body: jobBody(t)})
	w2 := newWorker(t, st, client, nil, new(recOutbox{}), clk, "w2")
	if err := w2.Process(t.Context(), second); err != nil {
		t.Fatalf("recovery Process(): %v", err)
	}
	if !second.acked.Load() {
		t.Fatal("recovery delivery not acked")
	}
}

func runUntilIdle(t *testing.T, wkr *worker.Worker, src worker.Source) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- wkr.Run(ctx, src)
	}()

	synctest.Wait()
	cancel()
	synctest.Wait()

	if err := <-done; err != nil {
		t.Fatalf("Run(): %v", err)
	}
}

func TestProcessSuccessAcksAfterMongo(t *testing.T) {
	t.Parallel()

	httpStub := new(stubHTTP{code: http.StatusOK})
	pub := new(recOutbox{})
	st := runSingleProcess(t, 5, httpStub, pub, ackExpect{
		status:   domain.StatusSucceeded,
		attempts: 1,
	})

	if httpStub.n.Load() != 1 || len(pub.snapshot()) != 0 {
		t.Fatalf("posts=%d intents=%d, want 1/0", httpStub.n.Load(), len(pub.snapshot()))
	}
	if got := getJob(t, st); got.Status != domain.StatusSucceeded || got.AttemptsDone != 1 {
		t.Fatalf("job = %+v, want succeeded/1", got)
	}
}

func TestProcessLogsOmitPayloadATSEC09(t *testing.T) {
	t.Parallel()

	const canary = "CANARY_SECRET_PAYLOAD_9f3a"

	clk := newClock()
	st := newStore(clk)

	rec := defaultRecord(5)
	rec.Payload = []byte(`{"secret":"` + canary + `"}`)
	mustInsertRecord(t, st, rec)

	core, logs := observer.New(zapcore.InfoLevel)
	wkr := worker.New(st, new(stubHTTP{code: http.StatusOK}), new(recOutbox{}), nil, zap.New(core), worker.Config{
		Now:          clk.Now,
		ParseEnqueue: broker.ParseEnqueue,
		WorkerID:     "w1",
	})

	if err := wkr.Process(t.Context(), new(memDelivery{body: jobBody(t)})); err != nil {
		t.Fatalf("Process(): %v", err)
	}

	deliveryLogs := logs.FilterMessage("delivery")
	if deliveryLogs.Len() < 1 {
		t.Fatal("expected delivery log")
	}

	fields := deliveryLogs.All()[0].ContextMap()
	for _, key := range [...]string{"job_id", "cycle", "attempt", "outcome"} {
		if _, ok := fields[key]; !ok {
			t.Fatalf("missing field %q in %v", key, fields)
		}
	}

	for _, entry := range logs.All() {
		blob := fmt.Sprintf("%s %v", entry.Message, entry.ContextMap())
		for _, leak := range [...]string{canary, testTarget, "Authorization", "Bearer"} {
			if strings.Contains(blob, leak) {
				t.Fatalf("log entry leaked %q: %s", leak, blob)
			}
		}
	}
}

func TestProcessRetryableDelayNotSleep(t *testing.T) {
	t.Parallel()

	pub := new(recOutbox{})
	st := runSingleProcess(
		t,
		5,
		new(stubHTTP{code: http.StatusServiceUnavailable}),
		pub,
		retryAckExpect("jobs.delay.1s", 1),
	)

	intents := pub.snapshot()
	if len(intents) != 1 || intents[0].Kind != dispatch.IntentRetry || intents[0].Queue != "jobs.delay.1s" {
		t.Fatalf("published intents = %+v, want single retry intent on jobs.delay.1s", intents)
	}
	if got := getJob(t, st); got.Status != domain.StatusQueued || got.AttemptsDone != 1 {
		t.Fatalf("job = %+v, want queued/1", got)
	}

	pending, err := st.ListPending(t.Context(), 8)
	if err != nil {
		t.Fatalf("ListPending(): %v", err)
	}
	if len(pending) != 1 || pending[0].Queue != "jobs.delay.1s" {
		t.Fatalf("pending = %+v, want single jobs.delay.1s intent", pending)
	}
}

func TestProcess408And429Retryable(t *testing.T) {
	t.Parallel()

	for _, code := range [...]int{http.StatusRequestTimeout, http.StatusTooManyRequests} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			t.Parallel()

			st := runSingleProcess(
				t,
				5,
				new(stubHTTP{code: code}),
				new(recOutbox{}),
				retryAckExpect("jobs.delay.1s", 1),
			)
			if got := getJob(t, st); got.Status != domain.StatusQueued {
				t.Fatalf("status = %s for %d, want %s", got.Status, code, domain.StatusQueued)
			}
		})
	}
}

func TestProcess404FailFastDead(t *testing.T) {
	t.Parallel()

	st := runSingleProcess(t, 5, new(stubHTTP{code: http.StatusNotFound}), new(recOutbox{}), deadAckExpect(1))
	if got := getJob(t, st); got.Status != domain.StatusDead || got.AttemptsDone != 1 {
		t.Fatalf("job = %+v, want dead/1", got)
	}
}

func TestProcessExhaustRetryableDead(t *testing.T) {
	t.Parallel()

	st := runSingleProcess(t, 1, new(stubHTTP{code: http.StatusBadGateway}), new(recOutbox{}), deadAckExpect(1))
	if got := getJob(t, st); got.Status != domain.StatusDead {
		t.Fatalf("status = %s, want %s", got.Status, domain.StatusDead)
	}
}

func TestProcessSSRFAndThreeXX(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		client *stubHTTP
		name   string
	}{
		{name: "blocked", client: new(stubHTTP{err: deliver.ErrBlocked})},
		{name: "301", client: new(stubHTTP{code: http.StatusMovedPermanently})},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			st := runSingleProcess(t, 5, tc.client, new(recOutbox{}), deadAckExpect(1))
			if got := getJob(t, st); got.Status != domain.StatusDead {
				t.Fatalf("status = %s, want %s", got.Status, domain.StatusDead)
			}
		})
	}
}

func TestDelayBucketRouting(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)
	mustInsert(t, st, 5)

	httpStub := new(seqHTTP{
		codes: []int{
			http.StatusInternalServerError,
			http.StatusInternalServerError,
			http.StatusOK,
		},
	})
	wkr := newWorker(t, st, httpStub, new(stubAux{}), nil, clk, "w2")
	body := jobBody(t)

	steps := [...]struct {
		queue   string
		advance time.Duration
	}{
		{queue: "jobs.delay.1s", advance: time.Second},
		{queue: "jobs.delay.2s", advance: 2 * time.Second},
	}

	for i, step := range steps {
		deliv := new(memDelivery{
			body:  body,
			onAck: assertPersistedAtAck(t, st, retryAckExpect(step.queue, i+1)),
		})
		if err := wkr.Process(t.Context(), deliv); err != nil {
			t.Fatalf("attempt %d Process(): %v", i+1, err)
		}
		if !deliv.acked.Load() {
			t.Fatalf("attempt %d not acked", i+1)
		}

		clk.Add(step.advance)
	}

	final := new(memDelivery{body: body})
	if err := wkr.Process(t.Context(), final); err != nil {
		t.Fatalf("attempt 3 Process(): %v", err)
	}
	if !final.acked.Load() {
		t.Fatal("attempt 3 not acked")
	}

	if got := getJob(t, st); got.Status != domain.StatusSucceeded || got.AttemptsDone != 3 || httpStub.n.Load() != 3 {
		t.Fatalf("status=%s attempts=%d posts=%d, want succeeded/3/3",
			got.Status, got.AttemptsDone, httpStub.n.Load())
	}
}

func TestProcessGhostMalformedDLQ(t *testing.T) {
	t.Parallel()

	t.Run("ghost", func(t *testing.T) {
		t.Parallel()

		dlqBody := processToAuxDLQ(t, jobBody(t))
		parsed, err := broker.ParseDLQ(dlqBody)
		if err != nil {
			t.Fatalf("ParseDLQ(): %v", err)
		}
		if parsed.Reason != "missing_document" || parsed.JobID != testJobID {
			t.Fatalf("ghost dlq = %+v, want reason=missing_document job_id=%s", parsed, testJobID)
		}
	})

	t.Run("malformed", func(t *testing.T) {
		t.Parallel()

		raw := []byte(`{`)
		assertMalformedDLQ(t, processToAuxDLQ(t, raw), raw)
	})
}

func TestProcessMalformedBodies(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name string
		body []byte
	}{
		{name: "empty", body: nil},
		{name: "short_job_id", body: []byte(`{"job_id":"aa"}`)},
		{name: "trailing_bytes", body: []byte(`{"job_id":"` + testJobID + `"}0`)},
		{name: "uppercase_id", body: []byte(`{"job_id":"AAAAAAAAAAAAAAAAAAAAAAAA"}`)},
		{
			name: "duplicate_job_id",
			body: []byte(`{"job_id":"0123456789abcdef01234567","job_id":"abcdef0123456789abcdef01"}`),
		},
		{name: "invalid_utf8", body: []byte("{\"job_id\":\"\xff\"}")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			assertMalformedDLQ(t, processToAuxDLQ(t, tc.body), tc.body)
		})
	}
}

func TestProcessUnknownJSONIsMalformed(t *testing.T) {
	t.Parallel()

	body, err := jsonv2.Marshal(map[string]string{"job_id": testJobID, "extra": "x"})
	if err != nil {
		t.Fatalf("Marshal(): %v", err)
	}

	assertMalformedDLQ(t, processToAuxDLQ(t, body), body)
}

func TestProcessAuxFailLeavesUnacked(t *testing.T) {
	t.Parallel()

	assertAuxFailureLeavesUnacked(t, []byte(`not-json`))
}

func TestProcessGhostAuxFailLeavesUnacked(t *testing.T) {
	t.Parallel()

	assertAuxFailureLeavesUnacked(t, jobBody(t))
}

func TestProcessNilAuxiliary(t *testing.T) {
	t.Parallel()

	for _, tc := range [...]struct {
		name string
		body []byte
	}{
		{name: "ghost", body: jobBody(t)},
		{name: "malformed", body: []byte(`{`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			clk := newClock()
			deliv := new(memDelivery{body: tc.body})
			wkr := newWorker(t, newStore(clk), new(stubHTTP{code: http.StatusOK}), nil, new(recOutbox{}), clk, "w1")

			if err := wkr.Process(t.Context(), deliv); !errors.Is(err, worker.ErrAuxiliary) {
				t.Fatalf("Process() err = %v, want %v", err, worker.ErrAuxiliary)
			}
			if deliv.acked.Load() {
				t.Fatal("acked without auxiliary")
			}
		})
	}
}

func TestProcessUnconfiguredReturnsErrUnconfigured(t *testing.T) {
	t.Parallel()

	t.Run("nil_worker", func(t *testing.T) {
		t.Parallel()

		var nilWorker *worker.Worker
		if err := nilWorker.Process(t.Context(), new(memDelivery{})); !errors.Is(err, worker.ErrUnconfigured) {
			t.Fatalf("Process() err = %v, want %v", err, worker.ErrUnconfigured)
		}
	})

	t.Run("nil_message", func(t *testing.T) {
		t.Parallel()

		clk := newClock()
		httpStub := new(stubHTTP{code: http.StatusOK})
		wkr := newWorker(t, newStore(clk), httpStub, nil, new(recOutbox{}), clk, "w-nil")
		if err := wkr.Process(t.Context(), nil); !errors.Is(err, worker.ErrUnconfigured) {
			t.Fatalf("Process(nil) err = %v, want %v", err, worker.ErrUnconfigured)
		}
		if httpStub.n.Load() != 0 {
			t.Fatalf("posts = %d, want 0", httpStub.n.Load())
		}
	})

	t.Run("missing_parse_enqueue", func(t *testing.T) {
		t.Parallel()

		wkr := worker.New(
			newStore(newClock()),
			new(stubHTTP{code: http.StatusOK}),
			nil,
			new(stubAux{}),
			nil,
			worker.Config{},
		)
		if err := wkr.Process(
			t.Context(),
			new(memDelivery{body: jobBody(t)}),
		); !errors.Is(
			err,
			worker.ErrUnconfigured,
		) {
			t.Fatalf("Process() err = %v, want %v", err, worker.ErrUnconfigured)
		}
	})
}

func TestProcessSkipHTTPOnTerminalAndNotBefore(t *testing.T) {
	t.Parallel()

	t.Run("terminal", func(t *testing.T) {
		t.Parallel()

		clk := newClock()
		st := newStore(clk)
		mustInsert(t, st, 5)

		httpStub := new(stubHTTP{code: http.StatusOK})
		wkr := newWorker(t, st, httpStub, nil, new(recOutbox{}), clk, "w1")

		if err := wkr.Process(t.Context(), new(memDelivery{body: jobBody(t)})); err != nil {
			t.Fatalf("first Process(): %v", err)
		}

		second := new(memDelivery{body: jobBody(t)})
		if err := wkr.Process(t.Context(), second); err != nil {
			t.Fatalf("terminal Process(): %v", err)
		}
		if httpStub.n.Load() != 1 || !second.acked.Load() {
			t.Fatalf("posts=%d acked=%v, want 1/true", httpStub.n.Load(), second.acked.Load())
		}
	})

	t.Run("not_before", func(t *testing.T) {
		t.Parallel()

		clk := newClock()
		st := newStore(clk)
		mustInsert(t, st, 5)

		httpStub := new(stubHTTP{code: http.StatusServiceUnavailable})
		wkr := newWorker(t, st, httpStub, nil, new(recOutbox{}), clk, "w1")

		if err := wkr.Process(t.Context(), new(memDelivery{body: jobBody(t)})); err != nil {
			t.Fatalf("503 Process(): %v", err)
		}

		early := new(memDelivery{body: jobBody(t)})
		if err := wkr.Process(t.Context(), early); err != nil {
			t.Fatalf("early Process(): %v", err)
		}
		if httpStub.n.Load() != 1 || !early.acked.Load() {
			t.Fatalf("posts=%d acked=%v, want 1/true", httpStub.n.Load(), early.acked.Load())
		}

		pending, err := st.ListPending(t.Context(), 8)
		if err != nil {
			t.Fatalf("ListPending(): %v", err)
		}
		if len(pending) != 1 || pending[0].Queue != "jobs.delay.1s" {
			t.Fatalf("early ack mutated pending = %+v, want single jobs.delay.1s intent", pending)
		}

		if _, err := st.Claim(
			t.Context(),
			deliver.ClaimIn{ID: testJobID, WorkerID: "late"},
		); !errors.Is(
			err,
			persist.ErrNotDue,
		) {
			t.Fatalf("Claim() err = %v, want %v", err, persist.ErrNotDue)
		}
	})
}

func TestProcessTwoWorkersOneClaim(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		clk := newClock()
		st := newStore(clk)
		mustInsert(t, st, 5)

		httpStub := new(stubHTTP{code: http.StatusOK})
		w1 := newWorker(t, st, httpStub, nil, new(recOutbox{}), clk, "alpha")
		w2 := newWorker(t, st, httpStub, nil, new(recOutbox{}), clk, "beta")
		d1 := new(memDelivery{body: jobBody(t)})
		d2 := new(memDelivery{body: jobBody(t)})

		start := make(chan struct{})
		for _, tc := range [...]struct {
			wkr   *worker.Worker
			deliv *memDelivery
			name  string
		}{
			{name: "alpha", wkr: w1, deliv: d1},
			{name: "beta", wkr: w2, deliv: d2},
		} {
			go func() {
				<-start
				if err := tc.wkr.Process(t.Context(), tc.deliv); err != nil {
					t.Errorf("%s Process(): %v", tc.name, err)
				}
			}()
		}

		synctest.Wait()
		close(start)
		synctest.Wait()

		if httpStub.n.Load() != 1 {
			t.Fatalf("posts = %d, want 1", httpStub.n.Load())
		}
		if !d1.acked.Load() || !d2.acked.Load() {
			t.Fatalf("acked = (%v, %v), want both true", d1.acked.Load(), d2.acked.Load())
		}
	})
}

func TestProcessAckOnSkipClaims(t *testing.T) {
	t.Parallel()

	for _, claimErr := range [...]error{
		deliver.ErrNotRunning,
		deliver.ErrClaimLost,
		deliver.ErrLeaseHeld,
		deliver.ErrNotDue,
		deliver.ErrTerminal,
	} {
		t.Run(claimErr.Error(), func(t *testing.T) {
			t.Parallel()

			httpStub := new(stubHTTP{code: http.StatusOK})
			deliv := new(memDelivery{body: jobBody(t)})
			wkr := newWorker(t, skipJobs{err: claimErr}, httpStub, nil, new(recOutbox{}), newClock(), "w1")

			if err := wkr.Process(t.Context(), deliv); err != nil {
				t.Fatalf("Process(): %v", err)
			}
			if !deliv.acked.Load() || httpStub.n.Load() != 0 {
				t.Fatalf("acked=%v posts=%d, want true/0", deliv.acked.Load(), httpStub.n.Load())
			}
		})
	}
}

func TestProcessClaimUnknownErrorDoesNotAck(t *testing.T) {
	t.Parallel()

	want := errors.New("mongo unavailable")
	httpStub := new(stubHTTP{code: http.StatusOK})
	deliv := new(memDelivery{body: jobBody(t)})
	wkr := newWorker(t, skipJobs{err: want}, httpStub, nil, new(recOutbox{}), newClock(), "w1")

	if err := wkr.Process(t.Context(), deliv); !errors.Is(err, want) {
		t.Fatalf("Process() err = %v, want %v", err, want)
	}
	if deliv.acked.Load() || httpStub.n.Load() != 0 {
		t.Fatalf("acked=%v posts=%d, want false/0", deliv.acked.Load(), httpStub.n.Load())
	}
}

func TestProcessDeliveryCap(t *testing.T) {
	t.Parallel()

	httpStub := new(stubHTTP{code: http.StatusOK})
	pub := new(recOutbox{})
	deliv := new(memDelivery{body: jobBody(t)})
	wkr := newWorker(t, capJobs{}, httpStub, nil, pub, newClock(), "w1")

	if err := wkr.Process(t.Context(), deliv); err != nil {
		t.Fatalf("Process(): %v", err)
	}

	intents := pub.snapshot()
	if httpStub.n.Load() != 0 || !deliv.acked.Load() || len(intents) != 1 || intents[0].Kind != dispatch.IntentDLQ {
		t.Fatalf("posts=%d acked=%v intents=%+v, want 0/true/[DLQ]",
			httpStub.n.Load(), deliv.acked.Load(), intents)
	}
}

func TestProcessDeliveryCapRealStoreATDELIV01(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := persistmem.New(clk.Now, time.Millisecond)
	mustInsert(t, st, 1)

	for range 4 {
		if _, err := st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: "crashed"}); err != nil {
			t.Fatalf("Claim(): %v", err)
		}
		clk.Add(2 * time.Millisecond)
		mustRecoverLease(t, st, testJobID)
	}

	httpStub := new(stubHTTP{code: http.StatusOK})
	pub := new(recOutbox{})
	deliv := new(memDelivery{
		body:  jobBody(t),
		onAck: assertPersistedAtAck(t, st, deadAckExpect(0)),
	})

	wkr := newWorker(t, st, httpStub, nil, pub, clk, "w1")
	if err := wkr.Process(t.Context(), deliv); err != nil {
		t.Fatalf("Process(): %v", err)
	}
	if httpStub.n.Load() != 0 || !deliv.acked.Load() {
		t.Fatalf("posts=%d acked=%v, want 0/true (AT-DELIV-01)", httpStub.n.Load(), deliv.acked.Load())
	}

	intents := pub.snapshot()
	if len(intents) != 1 || intents[0].Kind != dispatch.IntentDLQ || intents[0].Queue != domain.QueueDLQ {
		t.Fatalf("published = %+v, want single DLQ intent", intents)
	}
}

func TestProcessCommitFailDoesNotAck(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)
	mustInsert(t, st, 5)

	assertCommitFailNoAck(t, st, clk, new(stubHTTP{code: http.StatusOK}), new(memDelivery{body: jobBody(t)}))
}

func TestProcessCommitFailThenRecoverDuplicatesPOST(t *testing.T) {
	t.Parallel()

	httpStub := new(stubHTTP{code: http.StatusOK})
	runCommitFailThenRecover(t, httpStub, func() {
		if httpStub.n.Load() != 1 {
			t.Fatalf("posts = %d, want 1 before recover", httpStub.n.Load())
		}
	})

	if httpStub.n.Load() < 2 {
		t.Fatalf("AT-CRASH-01 duplicate POST posts=%d, want >= 2", httpStub.n.Load())
	}
}

func TestProcessCrashRecoveryReusesOutboundKeyATIDEM07(t *testing.T) {
	t.Parallel()

	httpRec := new(recordKeyHTTP{})
	runCommitFailThenRecover(t, httpRec, nil)

	wantKey := "hopper/" + testJobID + "/0/1"
	want := []string{wantKey, wantKey}
	if keys := httpRec.snapshot(); !slices.Equal(keys, want) {
		t.Fatalf("outbound keys = %v, want %v (AT-IDEM-07)", keys, want)
	}
}

func TestProcessOutboxPublishFailStillAcks(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)
	mustInsert(t, st, 5)

	deliv := new(memDelivery{body: jobBody(t)})
	wkr := newWorker(
		t,
		st,
		new(stubHTTP{code: http.StatusServiceUnavailable}),
		nil,
		new(recOutbox{err: errors.New("confirm")}),
		clk,
		"w1",
	)

	if err := wkr.Process(t.Context(), deliv); err != nil {
		t.Fatalf("Process(): %v", err)
	}
	if !deliv.acked.Load() {
		t.Fatal("expected ack despite outbox publish failure")
	}
	if got := getJob(t, st); got.Status != domain.StatusQueued {
		t.Fatalf("status = %s, want %s", got.Status, domain.StatusQueued)
	}
}

func TestProcessClipsLocalError(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)
	mustInsert(t, st, 5)

	deliv := new(memDelivery{body: jobBody(t)})
	wkr := newWorker(t, st, new(stubHTTP{err: errors.New(strings.Repeat("e", 2000))}), nil, new(recOutbox{}), clk, "w1")

	if err := wkr.Process(t.Context(), deliv); err != nil {
		t.Fatalf("Process(): %v", err)
	}
	if !deliv.acked.Load() {
		t.Fatal("expected delivery ack")
	}

	got := getJob(t, st)
	if len(got.Attempts) != 1 {
		t.Fatalf("attempts = %d, want 1", len(got.Attempts))
	}
	if gotRunes := utf8.RuneCountInString(got.Attempts[0].Error); gotRunes != maxErrorRunes {
		t.Fatalf("error runes = %d, want %d", gotRunes, maxErrorRunes)
	}
}

func TestProcessAckFailAfterSuccessThenRedelivery(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)
	mustInsert(t, st, 5)

	httpStub := new(stubHTTP{code: http.StatusOK})
	wkr := newWorker(t, st, httpStub, nil, new(recOutbox{}), clk, "w1")
	first := new(memDelivery{body: jobBody(t), ackErr: errors.New("channel")})

	if err := wkr.Process(t.Context(), first); err == nil {
		t.Fatal("Process() err = nil, want ack error")
	}
	if first.acked.Load() {
		t.Fatal("first delivery marked acked despite ack error")
	}
	if httpStub.n.Load() != 1 {
		t.Fatalf("posts = %d, want 1", httpStub.n.Load())
	}
	if got := getJob(t, st); got.Status != domain.StatusSucceeded {
		t.Fatalf("status = %s, want %s", got.Status, domain.StatusSucceeded)
	}

	second := new(memDelivery{body: jobBody(t)})
	if err := wkr.Process(t.Context(), second); err != nil {
		t.Fatalf("redelivery Process(): %v", err)
	}
	if !second.acked.Load() {
		t.Fatal("redelivery not acked")
	}
	if httpStub.n.Load() != 1 {
		t.Fatalf("second POST after mongo success posts=%d (AT-CRASH-02)", httpStub.n.Load())
	}
}

func (b *blockCtxHTTP) Post(ctx context.Context, _ deliver.HTTPRequest) (deliver.HTTPResult, error) {
	close(b.started)
	<-b.release

	if err := ctx.Err(); err != nil {
		b.ctxErr.Store(&err)

		return deliver.HTTPResult{}, err
	}

	return deliver.HTTPResult{StatusCode: http.StatusOK}, nil
}

func TestRunWithoutCancelDrainsInFlight(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)
	mustInsert(t, st, 3)

	httpStub := &blockCtxHTTP{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	wkr := newWorker(t, st, httpStub, nil, new(recOutbox{}), clk, "w-drain")
	deliv := new(memDelivery{body: jobBody(t)})
	src := new(chanSource{ch: make(chan worker.Delivery, 1)})
	src.ch <- deliv

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- wkr.Run(ctx, src)
	}()

	<-httpStub.started
	cancel()
	close(httpStub.release)

	if err := <-done; err != nil {
		t.Fatalf("Run() err = %v, want nil", err)
	}
	if errPtr := httpStub.ctxErr.Load(); errPtr != nil {
		t.Fatalf("in-flight HTTP saw canceled ctx: %v", *errPtr)
	}
	if !deliv.acked.Load() || deliv.nacked.Load() {
		t.Fatalf("in-flight delivery acked=%v nacked=%v, want true/false", deliv.acked.Load(), deliv.nacked.Load())
	}
	if got := getJob(t, st); got.Status != domain.StatusSucceeded {
		t.Fatalf("status = %s, want succeeded", got.Status)
	}
}

func TestRunCancel(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		clk := newClock()
		wkr := newWorker(t, newStore(clk), new(stubHTTP{code: http.StatusOK}), nil, new(recOutbox{}), clk, "w1")

		runUntilIdle(t, wkr, new(chanSource{ch: make(chan worker.Delivery)}))
	})
}

func TestRunNacksOnProcessErrorAndContinuesConsuming(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		clk := newClock()
		st := newStore(clk)
		mustInsert(t, st, 5)

		badMalformed := new(memDelivery{body: []byte(`not-json`)})
		good := new(memDelivery{body: jobBody(t)})

		src := new(chanSource{ch: make(chan worker.Delivery, 2)})
		src.ch <- badMalformed
		src.ch <- good

		wkr := newWorker(t, st, new(stubHTTP{code: http.StatusOK}), nil, new(recOutbox{}), clk, "w1")
		runUntilIdle(t, wkr, src)

		if !good.acked.Load() {
			t.Fatalf("good delivery not acked; bad nacked=%v requeue=%v",
				badMalformed.nacked.Load(), badMalformed.requeue.Load())
		}
		if !badMalformed.nacked.Load() || !badMalformed.requeue.Load() || badMalformed.acked.Load() {
			t.Fatalf("bad delivery nacked=%v requeue=%v acked=%v, want true/true/false",
				badMalformed.nacked.Load(), badMalformed.requeue.Load(), badMalformed.acked.Load())
		}
		if got := getJob(t, st); got.Status != domain.StatusSucceeded {
			t.Fatalf("status = %s, want %s", got.Status, domain.StatusSucceeded)
		}
	})
}

func TestRunGhostAndMalformedDLQConfirmFailureNacksATDLQ01(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		clk := newClock()
		st := newStore(clk)
		mustInsert(t, st, 5)

		ghost := new(memDelivery{body: marshalJobBody(t, "cccccccccccccccccccccccc")})
		malformed := new(memDelivery{body: []byte(`{"job_id":"bad"}`)})
		healthy := new(memDelivery{body: jobBody(t)})

		src := new(chanSource{ch: make(chan worker.Delivery, 3)})
		src.ch <- ghost
		src.ch <- malformed
		src.ch <- healthy

		wkr := newWorker(
			t,
			st,
			new(stubHTTP{code: http.StatusOK}),
			new(stubAux{err: broker.ErrNack}),
			new(recOutbox{}),
			clk,
			"w1",
		)
		runUntilIdle(t, wkr, src)

		if !healthy.acked.Load() {
			t.Fatalf("healthy delivery not acked; ghost nack=%v malformed nack=%v",
				ghost.nacked.Load(), malformed.nacked.Load())
		}

		for _, tc := range [...]struct {
			deliv *memDelivery
			name  string
		}{
			{name: "ghost", deliv: ghost},
			{name: "malformed", deliv: malformed},
		} {
			if tc.deliv.acked.Load() || !tc.deliv.nacked.Load() || !tc.deliv.requeue.Load() {
				t.Fatalf("%s AT-DLQ-01 acked=%v nacked=%v requeue=%v, want false/true/true",
					tc.name, tc.deliv.acked.Load(), tc.deliv.nacked.Load(), tc.deliv.requeue.Load())
			}
		}
	})
}

func TestRunReturnsErrorWhenNackFailsOrSourceFails(t *testing.T) {
	t.Parallel()

	t.Run("nil_worker", func(t *testing.T) {
		t.Parallel()

		var nilWorker *worker.Worker
		if err := nilWorker.Run(t.Context(), new(seqSource{})); !errors.Is(err, worker.ErrUnconfigured) {
			t.Fatalf("Run() err = %v, want %v", err, worker.ErrUnconfigured)
		}
	})

	t.Run("nil_source", func(t *testing.T) {
		t.Parallel()

		clk := newClock()
		wkr := newWorker(t, newStore(clk), new(stubHTTP{code: http.StatusOK}), nil, new(recOutbox{}), clk, "w1")
		if err := wkr.Run(t.Context(), nil); !errors.Is(err, worker.ErrUnconfigured) {
			t.Fatalf("Run() err = %v, want %v", err, worker.ErrUnconfigured)
		}
	})

	t.Run("nack_error", func(t *testing.T) {
		t.Parallel()

		clk := newClock()
		wkr := newWorker(t, newStore(clk), new(stubHTTP{code: http.StatusOK}), nil, new(recOutbox{}), clk, "w1")
		nackErr := errors.New("nack channel closed")
		bad := new(memDelivery{body: []byte(`bad`), nackErr: nackErr})

		if err := wkr.Run(t.Context(), new(seqSource{items: []worker.Delivery{bad}})); !errors.Is(err, nackErr) {
			t.Fatalf("Run() err = %v, want %v", err, nackErr)
		}
	})

	t.Run("source_error", func(t *testing.T) {
		t.Parallel()

		clk := newClock()
		wkr := newWorker(t, newStore(clk), new(stubHTTP{code: http.StatusOK}), nil, new(recOutbox{}), clk, "w1")
		srcErr := errors.New("deliveries closed")

		if err := wkr.Run(t.Context(), new(seqSource{err: srcErr})); !errors.Is(err, srcErr) {
			t.Fatalf("Run() err = %v, want %v", err, srcErr)
		}
	})
}

func TestWorkerConsumeIsolatesPanicAndContinues(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)
	mustInsert(t, st, 3)

	httpStub := new(stubHTTP{code: http.StatusOK})
	core, logs := observer.New(zapcore.WarnLevel)

	wkr := worker.New(st, httpStub, new(recOutbox{}), nil, zap.New(core), worker.Config{
		WorkerID: "w-panic",
		Now:      clk.Now,
		ParseEnqueue: func(body []byte) (string, error) {
			if string(body) == "panic" {
				panic("boom")
			}

			return broker.ParseEnqueue(body)
		},
	})

	goodAcked := make(chan struct{})
	bad := new(memDelivery{body: []byte("panic")})
	good := new(memDelivery{
		body:  jobBody(t),
		onAck: func() { close(goodAcked) },
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	src := new(chanSource{ch: make(chan worker.Delivery, 2)})
	src.ch <- bad
	src.ch <- good

	done := make(chan error, 1)
	go func() {
		done <- wkr.Run(ctx, src)
	}()

	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()

	select {
	case <-goodAcked:
	case <-timer.C:
		t.Fatal("subsequent delivery was not acked in time")
	}

	cancel()

	if err := <-done; err != nil {
		t.Fatalf("Run() err = %v, want nil", err)
	}

	if bad.acked.Load() || !bad.nacked.Load() || !bad.requeue.Load() {
		t.Fatalf("panicking delivery acked=%v nacked=%v requeue=%v, want false/true/true",
			bad.acked.Load(), bad.nacked.Load(), bad.requeue.Load())
	}

	if !good.acked.Load() || good.nacked.Load() {
		t.Fatalf("subsequent delivery acked=%v nacked=%v, want true/false",
			good.acked.Load(), good.nacked.Load())
	}

	if httpStub.n.Load() != 1 {
		t.Fatalf("http calls = %d, want 1", httpStub.n.Load())
	}

	if logs.FilterMessage("worker panic").Len() != 1 {
		t.Fatalf("worker panic log count = %d, want 1", logs.FilterMessage("worker panic").Len())
	}
}
