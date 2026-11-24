package worker_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
	"github.com/flexer2006/hopper/internal/worker"
)

type frozenClock struct {
	ts time.Time
	mu sync.Mutex
}

type memDelivery struct {
	body    []byte
	ackErr  error
	nackErr error
	onAck   func()
	acked   atomic.Bool
	nacked  atomic.Bool
	requeue atomic.Bool
}

type stubHTTP struct {
	err  error
	code int
	n    atomic.Int32
}

type stubAux struct {
	bodies [][]byte
	err    error
	mu     sync.Mutex
}

type recOutbox struct {
	intents []dispatch.Intent
	err     error

	mu sync.Mutex
}

type capJobs struct{}

type chanSource struct{ ch chan worker.Delivery }

type seqSource struct {
	items []worker.Delivery
	err   error
	idx   int
	mu    sync.Mutex
}

type failCommit struct{ *persistmem.Store }

type skipJobs struct{ err error }

type recordKeyHTTP struct {
	keys []string
	mu   sync.Mutex
}

const (
	testJobID  = "aaaaaaaaaaaaaaaaaaaaaaaa"
	testHash   = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	testTarget = "https://example.com/hook"
	testKey    = "idem-1"
)

var (
	_ deliver.HTTP            = (*stubHTTP)(nil)
	_ worker.AuxiliaryDLQ     = (*stubAux)(nil)
	_ deliver.OutboxPublisher = (*recOutbox)(nil)
	_ worker.Delivery         = (*memDelivery)(nil)
	_ worker.Source           = (*chanSource)(nil)
	_ worker.Source           = (*seqSource)(nil)
	_ deliver.Jobs            = capJobs{}
	_ deliver.Jobs            = skipJobs{}
	_ dispatch.Jobs           = (*persistmem.Store)(nil)
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func (c *frozenClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.ts
}

func (c *frozenClock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.ts = c.ts.Add(d)
}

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

func (a *stubAux) PublishGhostDLQ(_ context.Context, jobID string) error {
	if a.err != nil {
		return a.err
	}

	body, err := broker.MarshalGhostDLQ(jobID)
	if err != nil {
		return err
	}

	a.mu.Lock()
	a.bodies = append(a.bodies, body)
	a.mu.Unlock()

	return nil
}

func (a *stubAux) PublishMalformedDLQ(_ context.Context, raw []byte) error {
	if a.err != nil {
		return a.err
	}

	body, err := broker.MarshalMalformedDLQ(raw)
	if err != nil {
		return err
	}

	a.mu.Lock()
	a.bodies = append(a.bodies, body)
	a.mu.Unlock()

	return nil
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

	out := make([]dispatch.Intent, len(r.intents))
	copy(out, r.intents)

	return out
}

func (capJobs) Claim(_ context.Context, _ deliver.ClaimIn) (deliver.ClaimOut, error) {
	return deliver.ClaimOut{
		CapIntent: &dispatch.Intent{
			ID:         testJobID,
			Queue:      domain.QueueDLQ,
			Kind:       dispatch.IntentDLQ,
			Reason:     "attempts_exhausted",
			Generation: 2,
		},
	}, domain.ErrDeliveryCap
}

func (capJobs) CommitOutcome(_ context.Context, _ deliver.OutcomeIn) (dispatch.Intent, error) {
	return dispatch.Intent{}, errors.New("must not commit")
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

func (f *failCommit) CommitOutcome(_ context.Context, _ deliver.OutcomeIn) (dispatch.Intent, error) {
	return dispatch.Intent{}, errors.New("mongo down")
}

func newClock() *frozenClock {
	return new(frozenClock{ts: time.Date(2026, 8, 26, 12, 0, 0, 0, time.UTC)})
}

func newStore(clk *frozenClock) *persistmem.Store { return persistmem.New(clk.now, 30*time.Second) }

func mustInsert(t *testing.T, st *persistmem.Store, maxAttempts int) {
	t.Helper()

	err := st.Insert(t.Context(), enqueue.Record{
		Payload:     []byte(`{"n":1}`),
		ID:          testJobID,
		Target:      testTarget,
		ProducerKey: testKey,
		RequestHash: testHash,
		Type:        domain.TypeHTTPPost,
		MaxAttempts: maxAttempts,
	})
	if err != nil {
		t.Fatalf("Insert() err = %v", err)
	}
}

func jobBody(t *testing.T) []byte {
	t.Helper()

	body, err := broker.MarshalEnqueue(testJobID)
	if err != nil {
		t.Fatalf("MarshalEnqueue() err = %v", err)
	}

	return body
}

func newWorker(
	t *testing.T,
	jobs deliver.Jobs,
	client deliver.HTTP,
	aux worker.AuxiliaryDLQ,
	pub deliver.OutboxPublisher,
	clk *frozenClock,
	id string,
) *worker.Worker {
	t.Helper()

	return worker.New(jobs, client, pub, aux, nil, worker.Config{
		Now:          clk.now,
		ParseEnqueue: broker.ParseEnqueue,
		WorkerID:     id,
	})
}

func getJob(t *testing.T, st *persistmem.Store) query.Job {
	t.Helper()

	got, err := st.Get(t.Context(), testJobID)
	if err != nil {
		t.Fatalf("Get() err = %v", err)
	}

	return got
}

func TestProcessSuccessAcksAfterMongo(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)

	mustInsert(t, st, 5)

	httpStub := &stubHTTP{code: http.StatusOK}
	pub := &recOutbox{}
	var statusAtAck domain.Status
	var attemptsAtAck int
	deliv := &memDelivery{
		body: jobBody(t),
		onAck: func() {
			snap := getJob(t, st)
			statusAtAck = snap.Status
			attemptsAtAck = snap.AttemptsDone
		},
	}

	wkr := newWorker(t, st, httpStub, nil, pub, clk, "w1")

	err := wkr.Process(t.Context(), deliv)
	if err != nil {
		t.Fatalf("Process() err = %v", err)
	}

	if httpStub.n.Load() != 1 || !deliv.acked.Load() || len(pub.snapshot()) != 0 {
		t.Fatalf("posts=%d acked=%v intents=%d", httpStub.n.Load(), deliv.acked.Load(), len(pub.snapshot()))
	}

	if statusAtAck != domain.StatusSucceeded || attemptsAtAck != 1 {
		t.Fatalf("inside Ack() status=%s attempts=%d, want succeeded/1 (INV-01)", statusAtAck, attemptsAtAck)
	}

	got := getJob(t, st)
	if got.Status != domain.StatusSucceeded || got.AttemptsDone != 1 {
		t.Fatalf("job = %+v", got)
	}
}

func TestProcessLogsOmitPayloadATSEC09(t *testing.T) {
	t.Parallel()

	const canary = "CANARY_SECRET_PAYLOAD_9f3a"

	clk := newClock()
	st := newStore(clk)

	err := st.Insert(t.Context(), enqueue.Record{
		Payload:     []byte(`{"secret":"` + canary + `"}`),
		ID:          testJobID,
		Target:      testTarget,
		ProducerKey: testKey,
		RequestHash: testHash,
		Type:        domain.TypeHTTPPost,
		MaxAttempts: 5,
	})
	if err != nil {
		t.Fatal(err)
	}

	core, logs := observer.New(zapcore.InfoLevel)

	httpStub := &stubHTTP{code: http.StatusOK}
	wkr := worker.New(st, httpStub, &recOutbox{}, nil, zap.New(core), worker.Config{
		Now:          clk.now,
		ParseEnqueue: broker.ParseEnqueue,
		WorkerID:     "w1",
	})

	deliv := &memDelivery{body: jobBody(t)}
	err = wkr.Process(t.Context(), deliv)
	if err != nil {
		t.Fatalf("Process() err = %v", err)
	}

	got := logs.FilterMessage("delivery")
	if got.Len() < 1 {
		t.Fatal("expected delivery log")
	}

	entry := got.All()[0]
	fields := entry.ContextMap()
	for _, key := range [...]string{"job_id", "cycle", "attempt", "outcome"} {
		if _, ok := fields[key]; !ok {
			t.Fatalf("missing field %s in %v", key, fields)
		}
	}

	blob := fmt.Sprintf("%s %v", entry.Message, fields)
	for _, leak := range [...]string{canary, testTarget, "Authorization", "Bearer"} {
		if strings.Contains(blob, leak) {
			t.Fatalf("delivery log leaked %q: %s", leak, blob)
		}
	}
}

func assertPersistedAtAck(
	t *testing.T,
	st *persistmem.Store,
	wantStatus domain.Status,
	wantIntentKind, wantQueue string,
) func() {
	t.Helper()

	return func() {
		snap := getJob(t, st)
		if snap.Status != wantStatus {
			t.Errorf("inside Ack() status=%s, want %s (INV-01)", snap.Status, wantStatus)
		}

		pending, err := st.ListPending(t.Context(), 8)
		if err != nil {
			t.Errorf("inside Ack() ListPending err=%v (INV-01)", err)

			return
		}

		if wantIntentKind == "" {
			if len(pending) != 0 {
				t.Errorf("inside Ack() pending=%+v, want empty (INV-01)", pending)
			}

			return
		}

		if len(pending) != 1 || pending[0].Kind != wantIntentKind || pending[0].Queue != wantQueue {
			t.Errorf("inside Ack() pending=%+v, want kind=%s queue=%s (INV-01)", pending, wantIntentKind, wantQueue)
		}
	}
}

func TestProcessRetryableDelayNotSleep(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)

	mustInsert(t, st, 5)

	httpStub := &stubHTTP{code: http.StatusServiceUnavailable}
	pub := &recOutbox{}
	deliv := &memDelivery{
		body:  jobBody(t),
		onAck: assertPersistedAtAck(t, st, domain.StatusQueued, dispatch.IntentRetry, "jobs.delay.1s"),
	}

	wkr := newWorker(t, st, httpStub, nil, pub, clk, "w1")

	err := wkr.Process(t.Context(), deliv)
	if err != nil {
		t.Fatalf("Process() err = %v", err)
	}

	if !deliv.acked.Load() {
		t.Fatal("expected ack after retryable outcome")
	}

	intents := pub.snapshot()
	if len(intents) != 1 || intents[0].Kind != dispatch.IntentRetry || intents[0].Queue != "jobs.delay.1s" {
		t.Fatalf("published intents = %+v, want single retry intent", intents)
	}

	got := getJob(t, st)
	if got.Status != domain.StatusQueued || got.AttemptsDone != 1 {
		t.Fatalf("job = %+v", got)
	}

	pending, err := st.ListPending(t.Context(), 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(pending) != 1 || pending[0].Queue != "jobs.delay.1s" {
		t.Fatalf("pending = %+v err=%v", pending, err)
	}
}

func TestProcess408And429Retryable(t *testing.T) {
	t.Parallel()

	for _, code := range [...]int{http.StatusRequestTimeout, http.StatusTooManyRequests} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			t.Parallel()

			clk := newClock()
			st := newStore(clk)

			id := testJobID
			key := testKey + http.StatusText(code)

			err := st.Insert(t.Context(), enqueue.Record{
				Payload:     []byte(`{"n":1}`),
				ID:          id,
				Target:      testTarget,
				ProducerKey: key,
				RequestHash: testHash,
				Type:        domain.TypeHTTPPost,
				MaxAttempts: 5,
			})
			if err != nil {
				t.Fatalf("Insert() err = %v", err)
			}

			wkr := newWorker(t, st, &stubHTTP{code: code}, nil, &recOutbox{}, clk, "w1")

			deliv := &memDelivery{
				body:  jobBody(t),
				onAck: assertPersistedAtAck(t, st, domain.StatusQueued, dispatch.IntentRetry, "jobs.delay.1s"),
			}

			err = wkr.Process(t.Context(), deliv)
			if err != nil {
				t.Fatalf("Process() err = %v", err)
			}

			if !deliv.acked.Load() {
				t.Fatalf("expected ack for %d", code)
			}

			got := getJob(t, st)
			if got.Status != domain.StatusQueued {
				t.Fatalf("status = %s for %d", got.Status, code)
			}
		})
	}
}

func TestProcess404FailFastDead(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)

	mustInsert(t, st, 5)

	wkr := newWorker(t, st, &stubHTTP{code: http.StatusNotFound}, nil, &recOutbox{}, clk, "w1")
	deliv := &memDelivery{
		body:  jobBody(t),
		onAck: assertPersistedAtAck(t, st, domain.StatusDead, dispatch.IntentDLQ, domain.QueueDLQ),
	}

	err := wkr.Process(t.Context(), deliv)
	if err != nil {
		t.Fatalf("Process() err = %v", err)
	}

	if !deliv.acked.Load() {
		t.Fatal("expected ack after terminal 404")
	}

	got := getJob(t, st)
	if got.Status != domain.StatusDead || got.AttemptsDone != 1 {
		t.Fatalf("job = %+v", got)
	}
}

func TestProcessExhaustRetryableDead(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)

	mustInsert(t, st, 1)

	wkr := newWorker(t, st, &stubHTTP{code: http.StatusBadGateway}, nil, &recOutbox{}, clk, "w1")
	deliv := &memDelivery{
		body:  jobBody(t),
		onAck: assertPersistedAtAck(t, st, domain.StatusDead, dispatch.IntentDLQ, domain.QueueDLQ),
	}

	err := wkr.Process(t.Context(), deliv)
	if err != nil {
		t.Fatalf("Process() err = %v", err)
	}

	if !deliv.acked.Load() {
		t.Fatal("expected ack after exhausted retries")
	}

	got := getJob(t, st)
	if got.Status != domain.StatusDead {
		t.Fatalf("status = %s", got.Status)
	}
}

func TestProcessSSRFAndThreeXX(t *testing.T) {
	t.Parallel()

	t.Run("blocked", func(t *testing.T) {
		t.Parallel()

		clk := newClock()
		st := newStore(clk)

		mustInsert(t, st, 5)

		deliv := &memDelivery{
			body:  jobBody(t),
			onAck: assertPersistedAtAck(t, st, domain.StatusDead, dispatch.IntentDLQ, domain.QueueDLQ),
		}
		wkr := newWorker(t, st, &stubHTTP{err: deliver.ErrBlocked}, nil, &recOutbox{}, clk, "w1")
		err := wkr.Process(t.Context(), deliv)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !deliv.acked.Load() {
			t.Fatalf("Process() err = %v acked=%v", err, deliv.acked.Load())
		}

		if getJob(t, st).Status != domain.StatusDead {
			t.Fatal("want dead")
		}
	})

	t.Run("301", func(t *testing.T) {
		t.Parallel()

		clk := newClock()
		st := newStore(clk)

		err := st.Insert(t.Context(), enqueue.Record{
			Payload:     []byte(`{"n":1}`),
			ID:          testJobID,
			Target:      testTarget,
			ProducerKey: "idem-301",
			RequestHash: testHash,
			Type:        domain.TypeHTTPPost,
			MaxAttempts: 5,
		})
		if err != nil {
			t.Fatalf("Insert() err = %v", err)
		}

		deliv := &memDelivery{
			body:  jobBody(t),
			onAck: assertPersistedAtAck(t, st, domain.StatusDead, dispatch.IntentDLQ, domain.QueueDLQ),
		}
		wkr := newWorker(t, st, &stubHTTP{code: http.StatusMovedPermanently}, nil, &recOutbox{}, clk, "w1")
		err = wkr.Process(t.Context(), deliv)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !deliv.acked.Load() {
			t.Fatalf("Process() err = %v acked=%v", err, deliv.acked.Load())
		}

		if getJob(t, st).Status != domain.StatusDead {
			t.Fatal("want dead")
		}
	})
}

func TestProcessGhostMalformedDLQ(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)

	aux := &stubAux{}
	httpStub := &stubHTTP{code: http.StatusOK}

	wkr := newWorker(t, st, httpStub, aux, &recOutbox{}, clk, "w1")

	ghost := &memDelivery{body: jobBody(t)}
	err := wkr.Process(t.Context(), ghost)
	if err != nil {
		t.Fatalf("ghost Process() err = %v", err)
	}

	if !ghost.acked.Load() || httpStub.n.Load() != 0 || len(aux.bodies) != 1 {
		t.Fatalf("ghost acked=%v posts=%d dlq=%d", ghost.acked.Load(), httpStub.n.Load(), len(aux.bodies))
	}

	parsed, err := broker.ParseDLQ(aux.bodies[0])
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if parsed.Reason != "missing_document" || parsed.JobID != testJobID {
		t.Fatalf("ghost dlq = %+v err=%v", parsed, err)
	}

	raw := []byte(`{`)

	malformed := &memDelivery{body: raw}
	err = wkr.Process(t.Context(), malformed)
	if err != nil {
		t.Fatalf("malformed Process() err = %v", err)
	}

	if !malformed.acked.Load() || len(aux.bodies) != 2 {
		t.Fatal("malformed not acked")
	}

	parsed, err = broker.ParseDLQ(aux.bodies[1])
	sum := sha256.Sum256(raw)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if parsed.Reason != "malformed_message" || parsed.JobID != "" ||
		parsed.BodySHA256 != hex.EncodeToString(sum[:]) || parsed.BodySize == nil || *parsed.BodySize != 1 {
		t.Fatalf("malformed dlq = %+v err=%v", parsed, err)
	}
}

func TestProcessAuxFailLeavesUnacked(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)

	aux := &stubAux{err: errors.New("nack")}

	wkr := newWorker(t, st, &stubHTTP{code: http.StatusOK}, aux, &recOutbox{}, clk, "w1")
	deliv := &memDelivery{body: []byte(`not-json`)}

	err := wkr.Process(t.Context(), deliv)
	if err == nil {
		t.Fatal("Process() err = nil")
	}

	if deliv.acked.Load() {
		t.Fatal("acked after aux nack")
	}
}

func TestProcessSkipHTTPOnTerminalAndNotBefore(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)

	mustInsert(t, st, 5)

	httpStub := &stubHTTP{code: http.StatusOK}
	wkr := newWorker(t, st, httpStub, nil, &recOutbox{}, clk, "w1")

	err := wkr.Process(t.Context(), &memDelivery{body: jobBody(t)})
	if err != nil {
		t.Fatalf("success Process() err = %v", err)
	}

	second := &memDelivery{body: jobBody(t)}
	err = wkr.Process(t.Context(), second)
	if err != nil {
		t.Fatalf("terminal Process() err = %v", err)
	}

	if httpStub.n.Load() != 1 || !second.acked.Load() {
		t.Fatalf("posts=%d acked=%v", httpStub.n.Load(), second.acked.Load())
	}

	clk2 := newClock()
	st2 := newStore(clk2)
	err = st2.Insert(t.Context(), enqueue.Record{
		Payload:     []byte(`{"n":1}`),
		ID:          testJobID,
		Target:      testTarget,
		ProducerKey: "idem-nb",
		RequestHash: testHash,
		Type:        domain.TypeHTTPPost,
		MaxAttempts: 5,
	})
	if err != nil {
		t.Fatalf("Insert() err = %v", err)
	}

	http2 := &stubHTTP{code: http.StatusServiceUnavailable}
	wkr2 := newWorker(t, st2, http2, nil, &recOutbox{}, clk2, "w1")
	err = wkr2.Process(t.Context(), &memDelivery{body: jobBody(t)})
	if err != nil {
		t.Fatalf("503 Process() err = %v", err)
	}

	early := &memDelivery{body: jobBody(t)}
	err = wkr2.Process(t.Context(), early)
	if err != nil {
		t.Fatalf("early Process() err = %v", err)
	}

	if http2.n.Load() != 1 || !early.acked.Load() {
		t.Fatalf("not_before posts=%d acked=%v", http2.n.Load(), early.acked.Load())
	}

	pending, err := st2.ListPending(t.Context(), 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(pending) != 1 || pending[0].Queue != "jobs.delay.1s" {
		t.Fatalf("early ack mutated pending = %+v err=%v", pending, err)
	}

	_, err = st2.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: "late"})
	if !errors.Is(err, persist.ErrNotDue) {
		t.Fatalf("Claim() after early ack err = %v, want ErrNotDue", err)
	}
}

func TestProcessTwoWorkersOneClaim(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)

	mustInsert(t, st, 5)

	httpStub := &stubHTTP{code: http.StatusOK}

	w1 := newWorker(t, st, httpStub, nil, &recOutbox{}, clk, "alpha")
	w2 := newWorker(t, st, httpStub, nil, &recOutbox{}, clk, "beta")

	d1 := &memDelivery{body: jobBody(t)}
	d2 := &memDelivery{body: jobBody(t)}

	var wg sync.WaitGroup

	wg.Go(func() {
		err := w1.Process(t.Context(), d1)
		if err != nil {
			t.Errorf("w1 err = %v", err)
		}
	})
	wg.Go(func() {
		err := w2.Process(t.Context(), d2)
		if err != nil {
			t.Errorf("w2 err = %v", err)
		}
	})
	wg.Wait()

	if httpStub.n.Load() != 1 {
		t.Fatalf("posts = %d, want 1", httpStub.n.Load())
	}

	if !d1.acked.Load() || !d2.acked.Load() {
		t.Fatal("both deliveries must ack")
	}
}

func TestProcessAckOnSkipClaims(t *testing.T) {
	t.Parallel()

	httpStub := &stubHTTP{code: http.StatusOK}
	for _, err := range [...]error{
		deliver.ErrNotRunning,
		deliver.ErrClaimLost,
		deliver.ErrLeaseHeld,
		deliver.ErrNotDue,
		deliver.ErrTerminal,
	} {
		deliv := &memDelivery{body: jobBody(t)}
		wkr := newWorker(t, skipJobs{err: err}, httpStub, nil, &recOutbox{}, newClock(), "w1")
		procErr := wkr.Process(t.Context(), deliv)
		if procErr != nil {
			t.Fatalf("unexpected error: %v", procErr)
		}
		if !deliv.acked.Load() || httpStub.n.Load() != 0 {
			t.Fatalf("%v: err=%v acked=%v posts=%d", err, procErr, deliv.acked.Load(), httpStub.n.Load())
		}
	}
}

func TestProcessClaimUnknownErrorDoesNotAck(t *testing.T) {
	t.Parallel()

	want := errors.New("mongo unavailable")

	httpStub := &stubHTTP{code: http.StatusOK}
	deliv := &memDelivery{body: jobBody(t)}

	wkr := newWorker(t, skipJobs{err: want}, httpStub, nil, &recOutbox{}, newClock(), "w1")

	err := wkr.Process(t.Context(), deliv)
	if !errors.Is(err, want) {
		t.Fatalf("Process() err = %v, want mongo unavailable", err)
	}

	if deliv.acked.Load() || httpStub.n.Load() != 0 {
		t.Fatalf("unknown claim err acked=%v posts=%d", deliv.acked.Load(), httpStub.n.Load())
	}
}

func (s skipJobs) Claim(_ context.Context, _ deliver.ClaimIn) (deliver.ClaimOut, error) {
	return deliver.ClaimOut{}, s.err
}

func (skipJobs) CommitOutcome(_ context.Context, _ deliver.OutcomeIn) (dispatch.Intent, error) {
	return dispatch.Intent{}, errors.New("must not commit")
}

func TestProcessDeliveryCap(t *testing.T) {
	t.Parallel()

	httpStub := &stubHTTP{code: http.StatusOK}
	pub := &recOutbox{}
	deliv := &memDelivery{body: jobBody(t)}

	wkr := newWorker(t, capJobs{}, httpStub, nil, pub, newClock(), "w1")

	err := wkr.Process(t.Context(), deliv)
	if err != nil {
		t.Fatalf("Process() err = %v", err)
	}

	intents := pub.snapshot()
	if httpStub.n.Load() != 0 || !deliv.acked.Load() || len(intents) != 1 || intents[0].Kind != dispatch.IntentDLQ {
		t.Fatalf("cap path posts=%d acked=%v intents=%+v", httpStub.n.Load(), deliv.acked.Load(), intents)
	}
}

func TestProcessCommitFailDoesNotAck(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)

	mustInsert(t, st, 5)

	deliv := &memDelivery{body: jobBody(t)}
	failHTTP := &stubHTTP{code: http.StatusOK}

	wkr := worker.New(&failCommit{Store: st}, failHTTP, &recOutbox{}, nil, nil, worker.Config{
		Now:          clk.now,
		ParseEnqueue: broker.ParseEnqueue,
		WorkerID:     "w1",
	})

	err := wkr.Process(t.Context(), deliv)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if deliv.acked.Load() {
		t.Fatalf("err=%v acked=%v", err, deliv.acked.Load())
	}
}

func TestProcessCommitFailThenRecoverDuplicatesPOST(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := persistmem.New(clk.now, time.Millisecond)

	mustInsert(t, st, 5)

	httpStub := &stubHTTP{code: http.StatusOK}
	first := &memDelivery{body: jobBody(t)}

	wkr := worker.New(&failCommit{Store: st}, httpStub, &recOutbox{}, nil, nil, worker.Config{
		Now:          clk.now,
		ParseEnqueue: broker.ParseEnqueue,
		WorkerID:     "w1",
	})

	err := wkr.Process(t.Context(), first)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if first.acked.Load() {
		t.Fatalf("err=%v acked=%v", err, first.acked.Load())
	}

	if httpStub.n.Load() != 1 {
		t.Fatalf("posts = %d, want 1 before recover", httpStub.n.Load())
	}

	clk.add(2 * time.Millisecond)

	ok, err := st.RecoverExpiredLease(t.Context(), testJobID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatalf("recover ok=%v err=%v", ok, err)
	}

	second := &memDelivery{body: jobBody(t)}
	wkr2 := newWorker(t, st, httpStub, nil, &recOutbox{}, clk, "w2")

	err = wkr2.Process(t.Context(), second)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !second.acked.Load() {
		t.Fatalf("redelivery err=%v acked=%v", err, second.acked.Load())
	}

	if httpStub.n.Load() < 2 {
		t.Fatalf("AT-CRASH-01 duplicate POST posts=%d, want ≥2", httpStub.n.Load())
	}
}

func TestProcessOutboxPublishFailStillAcks(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)

	mustInsert(t, st, 5)

	deliv := &memDelivery{body: jobBody(t)}
	wkr := newWorker(
		t,
		st,
		&stubHTTP{code: http.StatusServiceUnavailable},
		nil,
		&recOutbox{err: errors.New("confirm")},
		clk,
		"w1",
	)

	err := wkr.Process(t.Context(), deliv)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !deliv.acked.Load() {
		t.Fatalf("err=%v acked=%v", err, deliv.acked.Load())
	}

	if getJob(t, st).Status != domain.StatusQueued {
		t.Fatal("mongo must be queued for retry")
	}
}

func TestProcessUnknownJSONIsMalformed(t *testing.T) {
	t.Parallel()

	aux := &stubAux{}
	wkr := newWorker(t, newStore(newClock()), &stubHTTP{code: http.StatusOK}, aux, &recOutbox{}, newClock(), "w1")
	body, err := json.Marshal(map[string]string{"job_id": testJobID, "extra": "x"})
	if err != nil {
		t.Fatal(err)
	}

	deliv := &memDelivery{body: body}
	err = wkr.Process(t.Context(), deliv)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !deliv.acked.Load() || len(aux.bodies) != 1 {
		t.Fatalf("extra field must be malformed dlq")
	}
}

func TestProcessClipsLocalError(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)

	mustInsert(t, st, 5)

	deliv := &memDelivery{body: jobBody(t)}
	wkr := newWorker(t, st, &stubHTTP{err: errors.New(strings.Repeat("e", 2000))}, nil, &recOutbox{}, clk, "w1")
	err := wkr.Process(t.Context(), deliv)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !deliv.acked.Load() {
		t.Fatalf("Process() err = %v acked=%v", err, deliv.acked.Load())
	}

	got := getJob(t, st)
	if len(got.Attempts) != 1 || len([]rune(got.Attempts[0].Error)) != 1024 {
		t.Fatalf("error runes = %d want 1024", len([]rune(got.Attempts[0].Error)))
	}
}

func TestProcessGhostAuxFailLeavesUnacked(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)

	aux := &stubAux{err: errors.New("nack")}
	httpStub := &stubHTTP{code: http.StatusOK}
	wkr := newWorker(t, st, httpStub, aux, &recOutbox{}, clk, "w1")
	deliv := &memDelivery{body: jobBody(t)}

	err := wkr.Process(t.Context(), deliv)
	if err == nil {
		t.Fatal("Process() err = nil")
	}

	if deliv.acked.Load() || httpStub.n.Load() != 0 {
		t.Fatalf("ghost aux fail acked=%v posts=%d", deliv.acked.Load(), httpStub.n.Load())
	}
}

func TestProcessNilAuxiliary(t *testing.T) {
	t.Parallel()

	deliv := &memDelivery{body: jobBody(t)}
	wkr := newWorker(t, newStore(newClock()), &stubHTTP{code: http.StatusOK}, nil, &recOutbox{}, newClock(), "w1")

	err := wkr.Process(t.Context(), deliv)
	if !errors.Is(err, worker.ErrAuxiliary) {
		t.Fatalf("Process() err = %v, want ErrAuxiliary", err)
	}

	if deliv.acked.Load() {
		t.Fatal("acked without auxiliary")
	}
}

func TestProcessUnconfiguredReturnsErrUnconfigured(t *testing.T) {
	t.Parallel()

	var nilWorker *worker.Worker
	if err := nilWorker.Process(t.Context(), &memDelivery{}); !errors.Is(err, worker.ErrUnconfigured) {
		t.Fatalf("nil worker err = %v", err)
	}

	wkr := worker.New(newStore(newClock()), &stubHTTP{code: http.StatusOK}, nil, &stubAux{}, nil, worker.Config{})
	if err := wkr.Process(t.Context(), &memDelivery{body: jobBody(t)}); !errors.Is(err, worker.ErrUnconfigured) {
		t.Fatalf("missing ParseEnqueue err = %v", err)
	}
}

func TestProcessAckFailAfterSuccessThenRedelivery(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)

	mustInsert(t, st, 5)

	httpStub := &stubHTTP{code: http.StatusOK}
	wkr := newWorker(t, st, httpStub, nil, &recOutbox{}, clk, "w1")
	first := &memDelivery{body: jobBody(t), ackErr: errors.New("channel")}

	err := wkr.Process(t.Context(), first)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if first.acked.Load() {
		t.Fatalf("ack fail err=%v acked=%v", err, first.acked.Load())
	}

	if httpStub.n.Load() != 1 {
		t.Fatalf("posts = %d, want 1", httpStub.n.Load())
	}

	got := getJob(t, st)
	if got.Status != domain.StatusSucceeded {
		t.Fatalf("status = %s, want succeeded", got.Status)
	}

	second := &memDelivery{body: jobBody(t)}
	err = wkr.Process(t.Context(), second)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !second.acked.Load() {
		t.Fatalf("redelivery err=%v acked=%v", err, second.acked.Load())
	}

	if httpStub.n.Load() != 1 {
		t.Fatalf("second POST after mongo success posts=%d (AT-CRASH-02)", httpStub.n.Load())
	}
}

func TestProcessMalformedBodies(t *testing.T) {
	t.Parallel()

	bodies := [...][]byte{
		{},
		[]byte(`{"job_id":"aa"}`),
		[]byte(`{"job_id":"` + testJobID + `"}0`),
	}

	for _, body := range bodies {
		aux := &stubAux{}
		httpStub := &stubHTTP{code: http.StatusOK}
		wkr := newWorker(t, newStore(newClock()), httpStub, aux, &recOutbox{}, newClock(), "w1")
		deliv := &memDelivery{body: body}

		err := wkr.Process(t.Context(), deliv)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !deliv.acked.Load() || httpStub.n.Load() != 0 || len(aux.bodies) != 1 {
			t.Fatalf("body=%q err=%v acked=%v posts=%d dlq=%d",
				body, err, deliv.acked.Load(), httpStub.n.Load(), len(aux.bodies))
		}

		parsed, parseErr := broker.ParseDLQ(aux.bodies[0])
		sum := sha256.Sum256(body)
		if parseErr != nil {
			t.Fatalf("unexpected error: %v", parseErr)
		}
		if parsed.Reason != "malformed_message" || parsed.JobID != "" ||
			parsed.BodySHA256 != hex.EncodeToString(sum[:]) {
			t.Fatalf("dlq = %+v err=%v", parsed, parseErr)
		}
	}
}

func TestRunCancel(t *testing.T) {
	t.Parallel()

	src := &chanSource{ch: make(chan worker.Delivery)}
	wkr := newWorker(t, newStore(newClock()), &stubHTTP{code: http.StatusOK}, nil, &recOutbox{}, newClock(), "w1")
	ctx, cancel := context.WithCancel(t.Context())

	done := make(chan error, 1)
	go func() {
		done <- wkr.Run(ctx, src)
	}()

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() err = %v", err)
		}

	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not return")
	}
}

func TestRunNacksOnProcessErrorAndContinuesConsuming(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)
	mustInsert(t, st, 5)

	badMalformed := &memDelivery{body: []byte(`not-json`)}
	good := &memDelivery{body: jobBody(t)}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	src := &chanSource{ch: make(chan worker.Delivery, 2)}
	src.ch <- badMalformed
	src.ch <- good

	httpStub := &stubHTTP{code: http.StatusOK}
	wkr := newWorker(t, st, httpStub, nil, &recOutbox{}, clk, "w1")

	done := make(chan error, 1)
	go func() {
		done <- wkr.Run(ctx, src)
	}()

	deadline := time.After(2 * time.Second)
	for !good.acked.Load() {
		select {
		case <-deadline:
			t.Fatalf(
				"good delivery not acked; bad nacked=%v requeue=%v",
				badMalformed.nacked.Load(),
				badMalformed.requeue.Load(),
			)
		case <-time.After(5 * time.Millisecond):
		}
	}

	cancel()

	if err := <-done; err != nil {
		t.Fatalf("Run() err = %v", err)
	}

	if !badMalformed.nacked.Load() || !badMalformed.requeue.Load() || badMalformed.acked.Load() {
		t.Fatalf("bad delivery nacked=%v requeue=%v acked=%v",
			badMalformed.nacked.Load(), badMalformed.requeue.Load(), badMalformed.acked.Load())
	}

	if getJob(t, st).Status != domain.StatusSucceeded {
		t.Fatal("expected subsequent delivery to succeed")
	}
}

func TestRunReturnsErrorWhenNackFailsOrSourceFails(t *testing.T) {
	t.Parallel()

	var nilWorker *worker.Worker
	if err := nilWorker.Run(t.Context(), &seqSource{}); !errors.Is(err, worker.ErrUnconfigured) {
		t.Fatalf("nil Run err = %v", err)
	}

	wkr := newWorker(t, newStore(newClock()), &stubHTTP{code: http.StatusOK}, nil, &recOutbox{}, newClock(), "w1")
	if err := wkr.Run(t.Context(), nil); !errors.Is(err, worker.ErrUnconfigured) {
		t.Fatalf("nil src Run err = %v", err)
	}

	nackErr := errors.New("nack channel closed")
	bad := &memDelivery{body: []byte(`bad`), nackErr: nackErr}
	err := wkr.Run(t.Context(), &seqSource{items: []worker.Delivery{bad}})
	if !errors.Is(err, nackErr) {
		t.Fatalf("Run() nack fail err = %v, want %v", err, nackErr)
	}

	srcErr := errors.New("deliveries closed")
	err = wkr.Run(t.Context(), &seqSource{err: srcErr})
	if !errors.Is(err, srcErr) {
		t.Fatalf("Run() src err = %v, want %v", err, srcErr)
	}
}

func (r *recordKeyHTTP) Post(_ context.Context, req deliver.HTTPRequest) (deliver.HTTPResult, error) {
	r.mu.Lock()
	r.keys = append(r.keys, domain.OutboundIdempotencyKey(req.JobID, req.Cycle, req.Attempt))
	r.mu.Unlock()

	return deliver.HTTPResult{StatusCode: http.StatusOK}, nil
}

func (r *recordKeyHTTP) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]string(nil), r.keys...)
}

func TestProcessDeliveryCapRealStoreATDELIV01(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := persistmem.New(clk.now, time.Millisecond)

	mustInsert(t, st, 1)

	for range 4 {
		if _, err := st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: "crashed"}); err != nil {
			t.Fatal(err)
		}

		clk.add(2 * time.Millisecond)

		ok, err := st.RecoverExpiredLease(t.Context(), testJobID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !ok {
			t.Fatalf("RecoverExpiredLease ok=%v err=%v", ok, err)
		}
	}

	httpStub := &stubHTTP{code: http.StatusOK}
	pub := &recOutbox{}
	deliv := &memDelivery{
		body:  jobBody(t),
		onAck: assertPersistedAtAck(t, st, domain.StatusDead, dispatch.IntentDLQ, domain.QueueDLQ),
	}

	wkr := newWorker(t, st, httpStub, nil, pub, clk, "w1")
	if err := wkr.Process(t.Context(), deliv); err != nil {
		t.Fatalf("Process() err = %v", err)
	}

	if httpStub.n.Load() != 0 || !deliv.acked.Load() {
		t.Fatalf("posts=%d acked=%v, want 0/true (AT-DELIV-01)", httpStub.n.Load(), deliv.acked.Load())
	}

	intents := pub.snapshot()
	if len(intents) != 1 || intents[0].Kind != dispatch.IntentDLQ || intents[0].Queue != domain.QueueDLQ {
		t.Fatalf("published = %+v, want DLQ intent", intents)
	}
}

func TestProcessCrashRecoveryReusesOutboundKeyATIDEM07(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := persistmem.New(clk.now, time.Millisecond)

	mustInsert(t, st, 5)

	httpRec := &recordKeyHTTP{}
	first := &memDelivery{body: jobBody(t)}

	w1 := worker.New(&failCommit{Store: st}, httpRec, &recOutbox{}, nil, nil, worker.Config{
		Now:          clk.now,
		ParseEnqueue: broker.ParseEnqueue,
		WorkerID:     "w1",
	})
	err := w1.Process(t.Context(), first)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if first.acked.Load() {
		t.Fatalf("expected commit failure before ack, err=%v acked=%v", err, first.acked.Load())
	}

	clk.add(2 * time.Millisecond)

	ok, err := st.RecoverExpiredLease(t.Context(), testJobID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatalf("RecoverExpiredLease ok=%v err=%v", ok, err)
	}

	second := &memDelivery{body: jobBody(t)}
	w2 := newWorker(t, st, httpRec, nil, &recOutbox{}, clk, "w2")
	if err = w2.Process(t.Context(), second); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !second.acked.Load() {
		t.Fatalf("recovery Process() err=%v acked=%v", err, second.acked.Load())
	}

	wantKey := "hopper/" + testJobID + "/0/1"
	keys := httpRec.snapshot()
	if len(keys) != 2 || keys[0] != wantKey || keys[1] != wantKey {
		t.Fatalf("outbound keys = %v, want [%s %s] (AT-IDEM-07)", keys, wantKey, wantKey)
	}
}

func TestRunGhostAndMalformedDLQConfirmFailureNacksATDLQ01(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := newStore(clk)
	mustInsert(t, st, 5)

	ghostBody, err := broker.MarshalEnqueue("cccccccccccccccccccccccc")
	if err != nil {
		t.Fatal(err)
	}

	ghost := &memDelivery{body: ghostBody}
	malformed := &memDelivery{body: []byte(`{"job_id":"bad"}`)}
	healthy := &memDelivery{body: jobBody(t)}

	aux := &stubAux{err: broker.ErrNack}
	src := &chanSource{ch: make(chan worker.Delivery, 3)}
	src.ch <- ghost
	src.ch <- malformed
	src.ch <- healthy

	wkr := newWorker(t, st, &stubHTTP{code: http.StatusOK}, aux, &recOutbox{}, clk, "w1")

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- wkr.Run(ctx, src)
	}()

	deadline := time.After(2 * time.Second)
	for !healthy.acked.Load() {
		select {
		case <-deadline:
			t.Fatalf("healthy delivery not acked; ghost nack=%v malformed nack=%v",
				ghost.nacked.Load(), malformed.nacked.Load())
		case <-time.After(5 * time.Millisecond):
		}
	}

	cancel()
	if err = <-done; err != nil {
		t.Fatalf("Run() err = %v", err)
	}

	for name, d := range map[string]*memDelivery{"ghost": ghost, "malformed": malformed} {
		if d.acked.Load() || !d.nacked.Load() || !d.requeue.Load() {
			t.Fatalf("%s AT-DLQ-01 acked=%v nacked=%v requeue=%v, want false/true/true",
				name, d.acked.Load(), d.nacked.Load(), d.requeue.Load())
		}
	}
}
