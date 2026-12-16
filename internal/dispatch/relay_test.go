package dispatch_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"
	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/testutil"
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
)

type dlqHit struct {
	id, reason string
	cycle      int
}

type panicJobs struct {
	*stubJobs
}

type recPub struct {
	err error
	got [][2]string
	dlq []dlqHit
	mu  sync.Mutex
}

type pubHit struct {
	queue, id string
	n         int
}

type bumpPub struct {
	st *persistmem.Store

	n  int
	mu sync.Mutex
}

const (
	testJobID  = "aaaaaaaaaaaaaaaaaaaaaaaa"
	testHash   = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	testTarget = "https://example.com/hook"
	testKey    = "idem-relay"
	testWorker = "worker-1"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func (p *recPub) PublishJob(_ context.Context, queue, jobID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.got = append(p.got, [2]string{queue, jobID})

	return p.err
}

func (p *recPub) PublishKnownDLQ(_ context.Context, id string, cycle int, reason string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.dlq = append(p.dlq, dlqHit{id: id, reason: reason, cycle: cycle})

	return p.err
}

func (p *recPub) dlqCalls() []dlqHit {
	p.mu.Lock()
	defer p.mu.Unlock()

	out := make([]dlqHit, len(p.dlq))
	copy(out, p.dlq)

	return out
}

func (p *recPub) last() pubHit {
	p.mu.Lock()
	defer p.mu.Unlock()

	if len(p.got) == 0 {
		return pubHit{}
	}

	row := p.got[len(p.got)-1]

	return pubHit{queue: row[0], id: row[1], n: len(p.got)}
}

func newClock() *testutil.FrozenClock {
	return testutil.NewFrozenClock(testutil.BaseTime())
}

func testRecord() enqueue.Record {
	return enqueue.Record{
		Payload:     []byte(`{"n":1}`),
		ID:          testJobID,
		Target:      testTarget,
		ProducerKey: testKey,
		RequestHash: testHash,
		Type:        domain.TypeHTTPPost,
		MaxAttempts: 5,
	}
}

func newRelay(t *testing.T, st *persistmem.Store, pub dispatch.Publisher) *dispatch.Relay {
	t.Helper()

	return dispatch.NewRelay(st, pub, dispatch.Config{
		Interval: time.Hour,
		Healing:  30 * time.Second,
		Limit:    dispatch.DefaultLimit,
	}, zap.NewNop())
}

func stopRelay(t *testing.T, stop func(context.Context) error) {
	t.Helper()

	err := stop(context.WithoutCancel(t.Context()))
	if err != nil {
		t.Fatal(err)
	}
}

func TestRelayPendingPublishMarksPublished(t *testing.T) {
	t.Parallel()

	st := seededStore(t)

	pub := new(recPub)
	rel := newRelay(t, st, pub)

	err := rel.TickPending(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	hit := pub.last()
	if hit.n != 1 || hit.queue != "jobs" || hit.id != testJobID {
		t.Fatalf("publish = %s %s n=%d", hit.queue, hit.id, hit.n)
	}

	err = st.MarkPublished(t.Context(), testJobID, 1)
	if err != nil {
		t.Fatalf("second mark gen 1 err = %v, want nil (idempotent published)", err)
	}
}

func TestRelayConfirmFailLeavesPending(t *testing.T) {
	t.Parallel()

	st := seededStore(t)

	pub := &recPub{err: errors.New("nack")}
	rel := newRelay(t, st, pub)

	err := rel.TickPending(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	err = st.MarkPublished(t.Context(), testJobID, 1)
	if err != nil {
		t.Fatalf("pending still markable err = %v", err)
	}
}

func TestRelayDueRetryPromotesToJobs(t *testing.T) {
	t.Parallel()

	st, clk, out := claimedJob(t)

	_, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Queue:        "jobs.delay.1s",
		Status:       domain.StatusQueued,
		DelaySeconds: 1,
		AttemptsDone: 1,
	})
	if err != nil {
		t.Fatal(err)
	}

	clk.Add(2 * time.Second)

	pub := new(recPub)
	rel := newRelay(t, st, pub)

	err = rel.TickPending(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	hit := pub.last()
	if hit.n != 1 || hit.queue != "jobs" {
		t.Fatalf("promoted queue = %s n=%d, want jobs", hit.queue, hit.n)
	}
}

func TestRelayFutureRetryPublishesDelayQueue(t *testing.T) {
	t.Parallel()

	st, _, out := claimedJob(t)

	_, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Queue:        "jobs.delay.1s",
		Status:       domain.StatusQueued,
		DelaySeconds: 60,
		AttemptsDone: 1,
	})
	if err != nil {
		t.Fatal(err)
	}

	pub := new(recPub)
	rel := newRelay(t, st, pub)

	err = rel.TickPending(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	hit := pub.last()
	if hit.n != 1 || hit.queue != "jobs.delay.1s" || hit.id != testJobID {
		t.Fatalf("not-due retry publish = %+v, want jobs.delay.1s", hit)
	}

	pending, err := st.ListPending(t.Context(), 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(pending) != 0 {
		t.Fatalf("pending after delay publish = %+v err=%v, want empty", pending, err)
	}
}

func TestRelayHealsDuePublished(t *testing.T) {
	t.Parallel()

	st, clk := seededClock(t)

	err := st.MarkPublished(t.Context(), testJobID, 1)
	if err != nil {
		t.Fatal(err)
	}

	clk.Add(30 * time.Second)

	pub := new(recPub)
	rel := newRelay(t, st, pub)

	err = rel.TickHealing(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	hit := pub.last()
	if hit.n != 1 || hit.queue != "jobs" {
		t.Fatalf("heal publish = %s n=%d", hit.queue, hit.n)
	}

	err = st.MarkPublished(t.Context(), testJobID, 2)
	if err != nil {
		t.Fatalf("heal marked gen 2 err=%v, want nil (idempotent published)", err)
	}
}

func TestRelayDoesNotHealFutureNotBefore(t *testing.T) {
	t.Parallel()

	st, clk, out := claimedJob(t)

	testutil.CommitPublishedRetry(t, st, st, testJobID, out.FenceToken, 60, 2)

	clk.Add(30 * time.Second)

	pub := new(recPub)
	rel := newRelay(t, st, pub)

	err := rel.TickHealing(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if hit := pub.last(); hit.n != 0 {
		t.Fatalf("healed early publishes=%d", hit.n)
	}
}

func (p *bumpPub) PublishJob(ctx context.Context, _, _ string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.n++
	if p.n != 1 {
		return nil
	}

	out, err := p.st.Claim(ctx, deliver.ClaimIn{ID: testJobID, WorkerID: testWorker})
	if err != nil {
		return err
	}

	_, err = p.st.CommitOutcome(ctx, deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Queue:        "jobs.delay.1s",
		Status:       domain.StatusQueued,
		DelaySeconds: 1,
		AttemptsDone: 1,
	})

	return err
}

func (p *bumpPub) PublishKnownDLQ(_ context.Context, _ string, _ int, _ string) error {
	return nil
}

func TestRelayStaleConfirmKeepsNewerPending(t *testing.T) {
	t.Parallel()

	st := seededStore(t)

	rel := newRelay(t, st, &bumpPub{st: st})

	err := rel.TickPending(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	err = st.MarkPublished(t.Context(), testJobID, 1)
	if !errors.Is(err, dispatch.ErrStaleGeneration) {
		t.Fatalf("gen 1 after overlap err = %v, want stale", err)
	}

	err = st.MarkPublished(t.Context(), testJobID, 2)
	if err != nil {
		t.Fatalf("gen 2 still pending err = %v", err)
	}
}

func TestRelayStartStopNoLeak(t *testing.T) {
	t.Parallel()

	st := persistmem.New(newClock().Now, 30*time.Second)
	rel := newRelay(t, st, new(recPub))
	stop := rel.Start(t.Context())
	err := stop(t.Context())
	if err != nil {
		t.Fatal(err)
	}
}

func TestRelayLoopTicksPendingOnInterval(t *testing.T) { //nolint:paralleltest // synctest.Test forbids T.Parallel
	synctest.Test(t, func(t *testing.T) {
		st := seededStore(t)

		pub := new(recPub)
		rel := dispatch.NewRelay(st, pub, dispatch.Config{
			Interval: time.Second,
			Healing:  30 * time.Second,
			Lease:    time.Hour,
			Limit:    8,
		}, zap.NewNop())
		stop := rel.Start(t.Context())
		defer stopRelay(t, stop)

		synctest.Wait()
		if pub.last().n != 0 {
			t.Fatal("published before first interval tick")
		}

		synctest.Sleep(time.Second)
		hit := pub.last()
		if hit.n != 1 || hit.queue != "jobs" || hit.id != testJobID {
			t.Fatalf("after interval publish = %+v", hit)
		}
	})
}

func TestRelayLoopTicksLeasesOnPeriod(t *testing.T) { //nolint:paralleltest // synctest.Test forbids T.Parallel
	synctest.Test(t, func(t *testing.T) {
		jobs := &stubJobs{expired: []string{testJobID}, recoverOK: true}
		rel := dispatch.NewRelay(jobs, new(recPub), dispatch.Config{
			Interval: time.Hour,
			Healing:  30 * time.Second,
			Lease:    time.Second,
			Limit:    8,
		}, zap.NewNop())
		stop := rel.Start(t.Context())
		defer stopRelay(t, stop)

		synctest.Wait()
		if got := jobs.snapshotRecovered(); len(got) != 0 {
			t.Fatalf("recovered before first lease tick: %v", got)
		}

		synctest.Sleep(time.Second)
		got := jobs.snapshotRecovered()
		if len(got) != 1 || got[0] != testJobID {
			t.Fatalf("recovered = %v", got)
		}
	})
}

func TestRelayPublishImmediate(t *testing.T) {
	t.Parallel()

	st := seededStore(t)

	pub := new(recPub)
	rel := newRelay(t, st, pub)

	err := rel.Publish(t.Context(), dispatch.Intent{
		ID:         testJobID,
		Queue:      "jobs",
		Kind:       dispatch.IntentEnqueue,
		Generation: 1,
	})
	if err != nil {
		t.Fatal(err)
	}

	hit := pub.last()
	if hit.n != 1 || hit.queue != "jobs" {
		t.Fatalf("immediate = %s n=%d", hit.queue, hit.n)
	}
}

func TestNewRelayDefaults(t *testing.T) {
	t.Parallel()

	if dispatch.DefaultLeaseScanInterval != 5*time.Second {
		t.Fatalf("DefaultLeaseScanInterval = %s, want 5s", dispatch.DefaultLeaseScanInterval)
	}

	rel := dispatch.NewRelay(persistmem.New(newClock().Now, time.Second), new(recPub), dispatch.Config{}, nil)
	if rel == nil {
		t.Fatal("NewRelay nil")
	}
}

func TestRelayTickPublishesNotDueRetryToDelayQueue(t *testing.T) {
	t.Parallel()

	st, _, claimed := claimedJob(t)

	_, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   claimed.FenceToken,
		Queue:        "jobs.delay.60s",
		Status:       domain.StatusQueued,
		DelaySeconds: 60,
		AttemptsDone: 1,
		Cycle:        claimed.Cycle,
	})
	if err != nil {
		t.Fatal(err)
	}

	pub := new(recPub)
	rel := newRelay(t, st, pub)
	err = rel.TickPending(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	hit := pub.last()
	if hit.n != 1 || hit.queue != "jobs.delay.60s" {
		t.Fatalf("not-due retry publish = %+v, want jobs.delay.60s", hit)
	}

	if markErr := st.MarkPublished(t.Context(), testJobID, 2); markErr != nil {
		t.Fatalf("expected generation 2 already published, err=%v", markErr)
	}
}

func TestRelayTickPromotesDueRetry(t *testing.T) {
	t.Parallel()

	st, clk, claimed := claimedJob(t)

	_, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   claimed.FenceToken,
		Queue:        "jobs.delay.1s",
		Status:       domain.StatusQueued,
		DelaySeconds: 1,
		AttemptsDone: 1,
		Cycle:        claimed.Cycle,
	})
	if err != nil {
		t.Fatal(err)
	}

	clk.Add(2 * time.Second)

	pub := new(recPub)
	rel := newRelay(t, st, pub)
	err = rel.TickPending(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	hit := pub.last()
	if hit.n != 1 || hit.queue != "jobs" {
		t.Fatalf("due retry publish = %+v", hit)
	}
}

func TestRelayKnownDLQContract(t *testing.T) {
	t.Parallel()

	st, clk, claimed := claimedJob(t)

	_, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   claimed.FenceToken,
		Queue:        domain.QueueDLQ,
		Status:       domain.StatusDead,
		AttemptsDone: 1,
		Cycle:        claimed.Cycle,
		Attempts: []domain.Attempt{{
			At:           clk.Now(),
			Error:        "http 404",
			Outcome:      domain.OutcomeFailure,
			FailureClass: domain.ClassTerminalHTTP,
			Cycle:        claimed.Cycle,
			Number:       1,
			StatusCode:   404,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	pub := new(recPub)
	rel := newRelay(t, st, pub)

	err = rel.TickPending(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if hit := pub.last(); hit.n != 0 {
		t.Fatalf("PublishJob called for IntentDLQ: %+v", hit)
	}

	dlqCalls := pub.dlqCalls()
	if len(dlqCalls) != 1 || dlqCalls[0].id != testJobID ||
		dlqCalls[0].cycle != claimed.Cycle || dlqCalls[0].reason != "terminal_http" {
		t.Fatalf("dlqCalls = %+v", dlqCalls)
	}

	body, err := broker.MarshalKnownDLQ(dlqCalls[0].id, dlqCalls[0].cycle, dlqCalls[0].reason)
	if err != nil {
		t.Fatal(err)
	}

	parsed, err := broker.ParseDLQ(body)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if parsed.Reason != "terminal_http" || parsed.Cycle == nil || *parsed.Cycle != 0 {
		t.Fatalf("ParseDLQ = %+v err=%v", parsed, err)
	}
}

func TestRelayNoStarvationWithManyNotDueRetries(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := persistmem.New(clk.Now, 30*time.Second)

	const retryCount = 70

	for i := range retryCount {
		id := fmt.Sprintf("%024x", i+1)
		err := st.Insert(t.Context(), enqueue.Record{
			Payload:     []byte(`{"n":1}`),
			ID:          id,
			Target:      testTarget,
			ProducerKey: fmt.Sprintf("retry-%d", i+1),
			RequestHash: testHash,
			Type:        domain.TypeHTTPPost,
			MaxAttempts: 5,
		})
		if err != nil {
			t.Fatal(err)
		}

		out, err := st.Claim(t.Context(), deliver.ClaimIn{ID: id, WorkerID: testWorker})
		if err != nil {
			t.Fatal(err)
		}

		clk.Add(time.Millisecond)

		_, err = st.CommitOutcome(t.Context(), deliver.OutcomeIn{
			ID:           id,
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
	}

	clk.Add(time.Second)

	enqueueID := fmt.Sprintf("%024x", retryCount+1)
	if err := st.Insert(t.Context(), enqueue.Record{
		Payload:     []byte(`{"n":1}`),
		ID:          enqueueID,
		Target:      testTarget,
		ProducerKey: "pending-enqueue",
		RequestHash: testHash,
		Type:        domain.TypeHTTPPost,
		MaxAttempts: 5,
	}); err != nil {
		t.Fatal(err)
	}

	pub := new(recPub)
	rel := dispatch.NewRelay(st, pub, dispatch.Config{
		Interval: time.Hour,
		Healing:  30 * time.Second,
		Limit:    dispatch.DefaultLimit,
	}, zap.NewNop())

	if err := rel.TickPending(t.Context()); err != nil {
		t.Fatal(err)
	}

	if err := rel.TickPending(t.Context()); err != nil {
		t.Fatal(err)
	}

	pub.mu.Lock()
	got := append([][2]string(nil), pub.got...)
	pub.mu.Unlock()

	var foundEnqueue bool
	for _, entry := range got {
		if entry[0] == domain.QueueJobs && entry[1] == enqueueID {
			foundEnqueue = true
		}
	}

	if !foundEnqueue || len(got) != retryCount+1 {
		t.Fatalf("published=%d foundEnqueue=%v", len(got), foundEnqueue)
	}
}

func TestRelayMarkPublishedStaleOrNotFoundIsNil(t *testing.T) {
	t.Parallel()

	for _, markErr := range [...]error{dispatch.ErrStaleGeneration, dispatch.ErrNotFound} {
		jobs := &stubJobs{markErr: markErr}
		pub := new(recPub)
		rel := dispatch.NewRelay(jobs, pub, dispatch.Config{Limit: 8}, zap.NewNop())

		err := rel.Publish(t.Context(), dispatch.Intent{
			ID:         testJobID,
			Queue:      domain.QueueJobs,
			Kind:       dispatch.IntentEnqueue,
			Generation: 1,
		})
		if err != nil {
			t.Fatalf("Publish() with MarkPublished=%v returned %v, want nil", markErr, err)
		}

		if pub.last().n != 1 {
			t.Fatalf("expected publish count 1, got %d", pub.last().n)
		}
	}
}

//nolint:paralleltest // synctest.Test forbids T.Parallel
func TestRelayLoopRunsHealingOnHealingIntervalAndBoundsTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		jobs := &stubJobs{}
		rel := dispatch.NewRelay(jobs, new(recPub), dispatch.Config{
			Interval: time.Second,
			Healing:  5 * time.Second,
			Lease:    time.Hour,
			Limit:    8,
		}, zap.NewNop())
		stop := rel.Start(t.Context())
		defer stopRelay(t, stop)

		synctest.Wait()
		synctest.Sleep(time.Second)

		if jobs.pendingCallsCount() != 1 || jobs.healingCallsCount() != 0 {
			t.Fatalf("after 1s pending=%d healing=%d, want 1/0", jobs.pendingCallsCount(), jobs.healingCallsCount())
		}

		if !jobs.sawDeadlines() {
			t.Fatal("expected per-tick context deadline")
		}

		synctest.Sleep(4 * time.Second)

		if jobs.healingCallsCount() != 1 {
			t.Fatalf("after 5s healing=%d, want 1", jobs.healingCallsCount())
		}
	})
}

func (p *panicJobs) ListPending(ctx context.Context, limit int) ([]dispatch.Intent, error) {
	if p.pendingCallsCount() == 0 {
		_, _ = p.stubJobs.ListPending(ctx, limit)

		panic("relay boom")
	}

	return p.stubJobs.ListPending(ctx, limit)
}

//nolint:paralleltest // synctest.Test forbids T.Parallel
func TestRelayLoopIsolatesPanicAndContinues(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		jobs := &panicJobs{stubJobs: &stubJobs{}}

		rel := dispatch.NewRelay(jobs, new(recPub), dispatch.Config{
			Interval: time.Second,
			Healing:  time.Hour,
			Lease:    time.Hour,
			Limit:    8,
		}, zap.NewNop())

		stop := rel.Start(t.Context())
		defer stopRelay(t, stop)

		synctest.Wait()
		synctest.Sleep(2 * time.Second)

		if got := jobs.pendingCallsCount(); got < 2 {
			t.Fatalf("ListPending calls = %d, want >= 2 after panic recovery", got)
		}
	})
}
