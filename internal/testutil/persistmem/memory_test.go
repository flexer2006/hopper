package persistmem_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/persist"
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
)

type frozenClock struct {
	ts time.Time
	mu sync.Mutex
}

const (
	testJobID  = "aaaaaaaaaaaaaaaaaaaaaaaa"
	testJobID2 = "cccccccccccccccccccccccc"
	testHash   = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	testTarget = "https://example.com/hook"
	testKey    = "idem-1"
	testWorker = "worker-1"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func newClock() *frozenClock {
	return &frozenClock{ts: time.Date(2026, 8, 26, 12, 0, 0, 0, time.UTC)}
}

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

func testRecord(id, key string, maxAttempts int) enqueue.Record {
	return enqueue.Record{
		Payload:     []byte(`{"n":1}`),
		ID:          id,
		Target:      testTarget,
		ProducerKey: key,
		RequestHash: testHash,
		Type:        domain.TypeHTTPPost,
		MaxAttempts: maxAttempts,
	}
}

func TestPersistMemPayloadLosslessAndPendingSettlement(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := persistmem.New(clk.now, 30*time.Second)

	raw := `{"id":9007199254740993,"dec":0.100000000000000005}`
	rec := testRecord(testJobID, testKey, 5)
	rec.Payload = []byte(raw)

	if err := st.Insert(t.Context(), rec); err != nil {
		t.Fatal(err)
	}

	got, err := st.Get(t.Context(), testJobID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(got.Payload) != raw {
		t.Fatalf("Get() payload = %s err=%v", got.Payload, err)
	}

	out, err := st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: testWorker})
	if err != nil {
		t.Fatal(err)
	}

	if string(out.Payload) != raw || out.Generation != 1 {
		t.Fatalf("Claim() payload=%s gen=%d", out.Payload, out.Generation)
	}

	intent, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Status:       domain.StatusSucceeded,
		AttemptsDone: 1,
		Cycle:        out.Cycle,
		Generation:   out.Generation,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if intent.ID != "" {
		t.Fatalf("CommitOutcome() = %+v err=%v", intent, err)
	}

	pending, err := st.ListPending(t.Context(), 10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(pending) != 0 {
		t.Fatalf("ListPending after success = %+v err=%v", pending, err)
	}

	existing, err := st.ByProducerKey(t.Context(), testKey)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if existing.DispatchStatus != dispatch.StatusPublished || existing.Status != domain.StatusSucceeded {
		t.Fatalf("ByProducerKey after success = %+v err=%v", existing, err)
	}
}

func TestPersistMemOutcomeGenerationAndMissingReturnsStaleFence(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := persistmem.New(clk.now, 30*time.Second)

	_, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:         testJobID,
		FenceToken: "abc",
		Status:     domain.StatusSucceeded,
	})
	if !errors.Is(err, persist.ErrStaleFence) {
		t.Fatalf("missing doc outcome err = %v, want ErrStaleFence", err)
	}

	if err = st.Insert(t.Context(), testRecord(testJobID, testKey, 5)); err != nil {
		t.Fatal(err)
	}

	out, err := st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: testWorker})
	if err != nil {
		t.Fatal(err)
	}

	_, err = st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:         testJobID,
		FenceToken: out.FenceToken,
		Status:     domain.StatusSucceeded,
		Generation: out.Generation + 1,
	})
	if !errors.Is(err, persist.ErrStaleFence) {
		t.Fatalf("wrong generation outcome err = %v, want ErrStaleFence", err)
	}
}

func TestPersistMemPromoteNotDueAndDeadIntentReason(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := persistmem.New(clk.now, 30*time.Second)

	if err := st.Insert(t.Context(), testRecord(testJobID, testKey, 5)); err != nil {
		t.Fatal(err)
	}

	out, err := st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: testWorker})
	if err != nil {
		t.Fatal(err)
	}

	retryIntent, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Queue:        "jobs.delay.10s",
		Status:       domain.StatusQueued,
		DelaySeconds: 10,
		AttemptsDone: 1,
		Generation:   out.Generation,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if retryIntent.NotBefore == nil || retryIntent.Generation != 2 {
		t.Fatalf("retryIntent = %+v err=%v", retryIntent, err)
	}

	_, err = st.PromoteDueRetry(t.Context(), testJobID, 2)
	if !errors.Is(err, dispatch.ErrRetryNotDue) {
		t.Fatalf("PromoteDueRetry before due err = %v, want ErrRetryNotDue", err)
	}

	clk.add(11 * time.Second)

	promoted, err := st.PromoteDueRetry(t.Context(), testJobID, 2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if promoted.Kind != dispatch.IntentEnqueue || promoted.Generation != 3 {
		t.Fatalf("PromoteDueRetry due = %+v err=%v", promoted, err)
	}

	out, err = st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: testWorker})
	if err != nil {
		t.Fatal(err)
	}

	deadIntent, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		Attempts: []domain.Attempt{{
			At:           clk.now(),
			Outcome:      domain.OutcomeFailure,
			FailureClass: domain.ClassTerminalHTTP,
			Cycle:        out.Cycle,
			Number:       2,
			StatusCode:   404,
		}},
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Status:       domain.StatusDead,
		AttemptsDone: 2,
		Cycle:        out.Cycle,
		Generation:   out.Generation,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if deadIntent.Kind != dispatch.IntentDLQ || deadIntent.Reason != string(domain.ClassTerminalHTTP) {
		t.Fatalf("deadIntent = %+v err=%v", deadIntent, err)
	}
}

func TestPersistMemPendingSortedByCreatedAtAndCapIntent(t *testing.T) {
	t.Parallel()

	clk := newClock()
	st := persistmem.New(clk.now, time.Second)

	if err := st.Insert(t.Context(), testRecord(testJobID2, "k2", 1)); err != nil {
		t.Fatal(err)
	}

	clk.add(time.Second)

	if err := st.Insert(t.Context(), testRecord(testJobID, testKey, 1)); err != nil {
		t.Fatal(err)
	}

	pending, err := st.ListPending(t.Context(), 10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(pending) != 2 || pending[0].ID != testJobID2 || pending[1].ID != testJobID {
		t.Fatalf("ListPending order = %+v err=%v", pending, err)
	}

	for range 4 {
		if _, claimErr := st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: testWorker}); claimErr != nil {
			t.Fatal(claimErr)
		}

		clk.add(2 * time.Second)

		ok, recErr := st.RecoverExpiredLease(t.Context(), testJobID)
		if recErr != nil {
			t.Fatalf("unexpected error: %v", recErr)
		}
		if !ok {
			t.Fatalf("RecoverExpiredLease = %v %v", ok, recErr)
		}
	}

	out, err := st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: testWorker})
	if !errors.Is(err, domain.ErrDeliveryCap) || out.CapIntent == nil || out.CapIntent.Kind != dispatch.IntentDLQ {
		t.Fatalf("cap Claim = %+v err=%v", out, err)
	}

	if err = st.Ping(t.Context()); !errors.Is(err, persist.ErrNotOpen) {
		t.Fatalf("Ping err = %v", err)
	}

	if err = st.Close(t.Context()); err != nil {
		t.Fatalf("Close err = %v", err)
	}
}
