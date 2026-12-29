package persist_test

import (
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/persist"
	"github.com/flexer2006/hopper/internal/query"
	"github.com/flexer2006/hopper/internal/replay"
	"github.com/flexer2006/hopper/internal/testutil"
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
)

const (
	testJobID  = "aaaaaaaaaaaaaaaaaaaaaaaa"
	testHash   = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	testTarget = "https://example.com/hook"
	testKey    = "idem-1"
	testWorker = "worker-1"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func newClock(t *testing.T) *testutil.FrozenClock {
	t.Helper()

	return testutil.NewFrozenClock(testutil.BaseTime())
}

func newStore(t *testing.T, clk *testutil.FrozenClock, lease time.Duration) *persistmem.Store {
	t.Helper()

	if clk == nil {
		clk = newClock(t)
	}

	return persistmem.New(clk.Now, lease)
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

func mustInsert(t *testing.T, st *persistmem.Store, rec enqueue.Record) {
	t.Helper()

	err := st.Insert(t.Context(), rec)
	if err != nil {
		t.Fatalf("Insert() err = %v", err)
	}
}

func mustClaim(t *testing.T, st *persistmem.Store) deliver.ClaimOut {
	t.Helper()

	out, err := st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: testWorker})
	if err != nil {
		t.Fatalf("Claim() err = %v", err)
	}

	return out
}

func TestInsertQueuedAndDuplicateKey(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, time.Second)
	mustInsert(t, st, testRecord(testJobID, testKey, 5))

	got, err := st.Get(t.Context(), testJobID)
	if err != nil {
		t.Fatalf("Get() err = %v", err)
	}

	if got.Status != domain.StatusQueued || got.Cycle != 0 || got.AttemptsDone != 0 {
		t.Fatalf("Get() = %+v", got)
	}

	existing, err := st.ByProducerKey(t.Context(), testKey)
	if err != nil {
		t.Fatalf("ByProducerKey() err = %v", err)
	}

	if existing.ID != testJobID || existing.DispatchStatus != "pending" || existing.RequestHash != testHash ||
		existing.Generation != 1 || existing.Kind != "enqueue" || existing.Queue != "jobs" {
		t.Fatalf("ByProducerKey() = %+v", existing)
	}

	err = st.Insert(t.Context(), testRecord("cccccccccccccccccccccccc", testKey, 5))
	if !errors.Is(err, persist.ErrDuplicateKey) {
		t.Fatalf("duplicate Insert() err = %v, want ErrDuplicateKey", err)
	}

	again, err := st.Get(t.Context(), testJobID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if again.ID != testJobID {
		t.Fatalf("original job missing after dup: %v %+v", err, again)
	}

	_, err = st.Get(t.Context(), "cccccccccccccccccccccccc")
	if !errors.Is(err, persist.ErrNotFound) {
		t.Fatalf("dup insert wrote second job: %v", err)
	}
}

func TestInsertValidationLeavesStoreEmpty(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, time.Second)
	err := st.Insert(t.Context(), testRecord("not-hex", testKey, 5))
	if !errors.Is(err, persist.ErrInvalidID) {
		t.Fatalf("Insert() err = %v, want ErrInvalidID", err)
	}

	_, err = st.Get(t.Context(), "not-hex")
	if !errors.Is(err, persist.ErrNotFound) {
		t.Fatalf("Get() after failed insert err = %v", err)
	}

	_, err = st.ByProducerKey(t.Context(), testKey)
	if !errors.Is(err, persist.ErrNotFound) {
		t.Fatalf("ByProducerKey() after failed insert err = %v", err)
	}

	oversize := testRecord(testJobID, testKey, 5)
	oversize.Payload = []byte(`[]`)

	err = st.Insert(t.Context(), oversize)
	if !errors.Is(err, persist.ErrPayload) {
		t.Fatalf("Insert() array payload err = %v, want ErrPayload", err)
	}
}

func TestClaimSuccessAndStaleFence(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))
	out := mustClaim(t, st)

	if out.Status != domain.StatusRunning || out.Attempt != 1 || out.FenceToken == "" ||
		out.Target != testTarget || out.MaxAttempts != 5 || len(out.Payload) == 0 {
		t.Fatalf("Claim() = %+v", out)
	}

	got, err := st.Get(t.Context(), testJobID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Status != domain.StatusRunning {
		t.Fatalf("Get() after claim = %+v %v", got, err)
	}

	_, err = st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   "deadbeefdeadbeefdeadbeefdeadbeef",
		Status:       domain.StatusSucceeded,
		AttemptsDone: 1,
	})
	if !errors.Is(err, persist.ErrStaleFence) {
		t.Fatalf("stale fence err = %v", err)
	}

	_, err = st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Status:       domain.StatusSucceeded,
		AttemptsDone: 1,
	})
	if err != nil {
		t.Fatalf("CommitOutcome() err = %v", err)
	}

	got, err = st.Get(t.Context(), testJobID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Status != domain.StatusSucceeded {
		t.Fatalf("Get() after success = %+v %v", got, err)
	}

	_, err = st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: testWorker})
	if !errors.Is(err, persist.ErrTerminal) {
		t.Fatalf("Claim() terminal err = %v", err)
	}
}

func TestSuccessOutcomeDoesNotBumpGeneration(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))

	err := st.MarkPublished(t.Context(), testJobID, 1)
	if err != nil {
		t.Fatalf("MarkPublished(1) err = %v", err)
	}

	out := mustClaim(t, st)
	_, err = st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Status:       domain.StatusSucceeded,
		AttemptsDone: 1,
	})
	if err != nil {
		t.Fatalf("CommitOutcome() err = %v", err)
	}

	err = st.MarkPublished(t.Context(), testJobID, 2)
	if !errors.Is(err, persist.ErrStaleGeneration) {
		t.Fatalf("MarkPublished(2) after success err = %v, want stale", err)
	}

	err = st.MarkPublished(t.Context(), testJobID, 1)
	if err != nil {
		t.Fatalf("MarkPublished(1) already published err = %v, want nil", err)
	}
}

func TestRetryOutcomeNotBeforeAndGenerationCAS(t *testing.T) {
	t.Parallel()

	clk := newClock(t)
	st := newStore(t, clk, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))

	err := st.MarkPublished(t.Context(), testJobID, 1)
	if err != nil {
		t.Fatalf("MarkPublished(1) err = %v", err)
	}

	out := mustClaim(t, st)
	_, err = st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Queue:        "jobs.delay.1s",
		Status:       domain.StatusQueued,
		DelaySeconds: 1,
		AttemptsDone: 1,
	})
	if err != nil {
		t.Fatalf("CommitOutcome() err = %v", err)
	}

	err = st.MarkPublished(t.Context(), testJobID, 1)
	if !errors.Is(err, persist.ErrStaleGeneration) {
		t.Fatalf("stale gen 1 err = %v", err)
	}

	err = st.MarkPublished(t.Context(), testJobID, 2)
	if err != nil {
		t.Fatalf("MarkPublished(2) err = %v", err)
	}

	_, err = st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: testWorker})
	if !errors.Is(err, persist.ErrNotDue) {
		t.Fatalf("Claim() before due err = %v, want ErrNotDue", err)
	}

	clk.Add(2 * time.Second)
	out = mustClaim(t, st)
	if out.Attempt != 2 {
		t.Fatalf("retry Claim() attempt = %d", out.Attempt)
	}
}

func TestClaimCompetingOneWinner(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))

	const n = 8

	var wg sync.WaitGroup
	errs := make([]error, n)

	for i := range n {
		wg.Go(func() {
			_, errs[i] = st.Claim(t.Context(), deliver.ClaimIn{
				ID:       testJobID,
				WorkerID: testWorker,
			})
		})
	}
	wg.Wait()

	wins := 0
	for i := range n {
		if errs[i] == nil {
			wins++
			continue
		}

		if !errors.Is(errs[i], persist.ErrLeaseHeld) {
			t.Fatalf("loser err = %v, want ErrLeaseHeld", errs[i])
		}
	}

	if wins != 1 {
		t.Fatalf("winners = %d, want 1", wins)
	}
}

func TestDeliveryStartsCap(t *testing.T) {
	t.Parallel()

	clk := newClock(t)
	st := newStore(t, clk, time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 1))

	for range 4 {
		_ = mustClaim(t, st)
		clk.Add(2 * time.Second)
		ok, err := st.RecoverExpiredLease(t.Context(), testJobID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !ok {
			t.Fatalf("RecoverExpiredLease() ok=%v err=%v", ok, err)
		}
	}

	_, err := st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: testWorker})
	if !errors.Is(err, domain.ErrDeliveryCap) {
		t.Fatalf("cap Claim() err=%v", err)
	}

	got, err := st.Get(t.Context(), testJobID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Status != domain.StatusDead {
		t.Fatalf("Get() after cap = %+v %v", got, err)
	}
}

func TestRecoverExpiredLeaseFakeClock(t *testing.T) {
	t.Parallel()

	clk := newClock(t)
	st := newStore(t, clk, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))
	mustClaim(t, st)

	ok, err := st.RecoverExpiredLease(t.Context(), testJobID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Fatalf("unexpired recover ok=%v err=%v", ok, err)
	}

	clk.Add(31 * time.Second)
	ok, err = st.RecoverExpiredLease(t.Context(), testJobID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatalf("expired recover ok=%v err=%v", ok, err)
	}

	got, err := st.Get(t.Context(), testJobID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Status != domain.StatusQueued {
		t.Fatalf("Get() after lease recover = %+v %v", got, err)
	}

	err = st.MarkPublished(t.Context(), testJobID, 1)
	if !errors.Is(err, persist.ErrStaleGeneration) {
		t.Fatalf("gen 1 after recover err = %v", err)
	}

	err = st.MarkPublished(t.Context(), testJobID, 2)
	if err != nil {
		t.Fatalf("MarkPublished(2) err = %v", err)
	}

	ok, err = st.RecoverExpiredLease(t.Context(), "dddddddddddddddddddddddd")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Fatalf("missing recover ok=%v err=%v", ok, err)
	}
}

func TestClaimVsExpiredLeaseRecoverRace(t *testing.T) {
	t.Parallel()

	for range 32 {
		clk := newClock(t)
		st := newStore(t, clk, 30*time.Second)

		mustInsert(t, st, testRecord(testJobID, testKey, 5))
		mustClaim(t, st)

		clk.Add(31 * time.Second)

		var wg sync.WaitGroup

		wg.Go(func() {
			_, recErr := st.RecoverExpiredLease(t.Context(), testJobID)
			if recErr != nil {
				t.Errorf("RecoverExpiredLease: %v", recErr)
			}
		})
		wg.Go(func() {
			_, claimErr := st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: testWorker})
			if claimErr != nil && !errors.Is(claimErr, persist.ErrNotRunning) {
				t.Errorf("Claim: %v", claimErr)
			}
		})
		wg.Wait()

		got, err := st.Get(t.Context(), testJobID)
		if err != nil {
			t.Fatalf("Get() after race err = %v", err)
		}

		switch got.Status {
		case domain.StatusQueued, domain.StatusRunning:
		default:
			t.Fatalf("after race status = %s", got.Status)
		}
	}
}

func TestDeadOutcomeReplayAndCap(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, 30*time.Second)
	mustInsert(t, st, testRecord(testJobID, testKey, 5))

	_, err := st.Replay(t.Context(), replay.Request{ID: testJobID, By: "ops"})
	if !errors.Is(err, persist.ErrReplayNotDead) {
		t.Fatalf("replay queued err = %v", err)
	}

	for range domain.ReplayCap {
		out := mustClaim(t, st)
		_, err = st.CommitOutcome(t.Context(), deliver.OutcomeIn{
			ID:           testJobID,
			FenceToken:   out.FenceToken,
			Status:       domain.StatusDead,
			AttemptsDone: 1,
			Cycle:        out.Cycle,
		})
		if err != nil {
			t.Fatalf("dead outcome err = %v", err)
		}
		_, err = st.Replay(t.Context(), replay.Request{ID: testJobID, By: "ops"})
		if err != nil {
			t.Fatalf("Replay() err = %v", err)
		}
	}

	out := mustClaim(t, st)
	_, err = st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Status:       domain.StatusDead,
		AttemptsDone: 1,
		Cycle:        domain.ReplayCap,
	})
	if err != nil {
		t.Fatalf("final dead err = %v", err)
	}

	_, err = st.Replay(t.Context(), replay.Request{ID: testJobID, By: "ops"})
	if !errors.Is(err, persist.ErrReplayCap) {
		t.Fatalf("Replay() at cap err = %v, want ErrReplayCap", err)
	}
}

func TestClaimValidationAndMissing(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, time.Second)
	_, err := st.Claim(t.Context(), deliver.ClaimIn{WorkerID: testWorker})
	if !errors.Is(err, persist.ErrInvalidID) {
		t.Fatalf("empty id err = %v", err)
	}

	_, err = st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: strings.Repeat("w", 129)})
	if !errors.Is(err, persist.ErrWorkerID) {
		t.Fatalf("long worker err = %v", err)
	}

	_, err = st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: testWorker})
	if !errors.Is(err, persist.ErrNotFound) {
		t.Fatalf("missing claim err = %v", err)
	}

	_, err = st.Get(t.Context(), testJobID)
	if !errors.Is(err, persist.ErrNotFound) {
		t.Fatalf("missing get err = %v", err)
	}

	_, err = st.Replay(t.Context(), replay.Request{})
	if !errors.Is(err, persist.ErrInvalidID) {
		t.Fatalf("empty replay id err = %v", err)
	}
}

func TestQueryJobTypeOmitsInternalFields(t *testing.T) {
	t.Parallel()

	rt := reflect.TypeFor[query.Job]()
	for field := range rt.Fields() {
		name := field.Name
		switch name {
		case "FenceToken", "Dispatch", "RequestHash", "ProducerKey", "ClaimedBy", "ClaimExpiresAt",
			"DeliveryStarts", "NotBefore":
			t.Fatalf("query.Job exposes %s (SEC-18)", name)
		}
	}
}

func TestCommitOutcomeWrongCycleAfterReplay(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))

	out := mustClaim(t, st)
	_, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Status:       domain.StatusDead,
		AttemptsDone: 1,
		Cycle:        out.Cycle,
	})
	if err != nil {
		t.Fatalf("dead outcome err = %v", err)
	}

	_, err = st.Replay(t.Context(), replay.Request{ID: testJobID, By: "ops"})
	if err != nil {
		t.Fatalf("Replay() err = %v", err)
	}

	out = mustClaim(t, st)
	_, err = st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Status:       domain.StatusDead,
		AttemptsDone: 1,
		Cycle:        0,
	})
	if !errors.Is(err, persist.ErrStaleFence) {
		t.Fatalf("omitted cycle after replay err = %v, want ErrStaleFence", err)
	}

	_, err = st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Status:       domain.StatusDead,
		AttemptsDone: 1,
		Cycle:        out.Cycle,
	})
	if err != nil {
		t.Fatalf("matching cycle outcome err = %v", err)
	}

	got, err := st.Get(t.Context(), testJobID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Cycle != 1 || got.Status != domain.StatusDead {
		t.Fatalf("Get() after replay outcome = %+v %v", got, err)
	}
}

func TestCommitOutcomeRejectsRunning(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, time.Second)
	_, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:         testJobID,
		FenceToken: "aa",
		Status:     domain.StatusRunning,
	})
	if !errors.Is(err, persist.ErrInvalidStatus) {
		t.Fatalf("running outcome err = %v", err)
	}
}

func TestStoreCloseNilSafe(t *testing.T) {
	t.Parallel()

	var st *persist.Store
	err := st.Close(t.Context())
	if err != nil {
		t.Fatalf("nil Close() err = %v", err)
	}

	err = newStore(t, nil, 0).Close(t.Context())
	if err != nil {
		t.Fatalf("memory Close() err = %v", err)
	}
}

func TestClaimEmptyWorker(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, time.Second)
	_, err := st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID})
	if !errors.Is(err, persist.ErrWorkerID) {
		t.Fatalf("empty worker err = %v", err)
	}

	_, err = st.Replay(t.Context(), replay.Request{ID: testJobID, By: strings.Repeat("b", 129)})
	if !errors.Is(err, persist.ErrWorkerID) {
		t.Fatalf("long replay by err = %v", err)
	}
}

func TestInsertMoreValidation(t *testing.T) {
	t.Parallel()

	st := persistmem.New(nil, 0)

	rec := testRecord(testJobID, testKey, 5)
	rec.RequestHash = "zz"

	err := st.Insert(t.Context(), rec)
	if !errors.Is(err, persist.ErrInvalidHash) {
		t.Fatalf("bad hash err = %v", err)
	}

	rec = testRecord(testJobID, "", 5)
	err = st.Insert(t.Context(), rec)
	if !errors.Is(err, persist.ErrInvalidKey) {
		t.Fatalf("empty key err = %v", err)
	}

	rec = testRecord(testJobID, strings.Repeat("k", 257), 5)
	err = st.Insert(t.Context(), rec)
	if !errors.Is(err, persist.ErrInvalidKey) {
		t.Fatalf("long key err = %v", err)
	}

	rec = testRecord(testJobID, testKey, 5)
	rec.Target = "not-a-url"
	err = st.Insert(t.Context(), rec)
	if err == nil {
		t.Fatal("invalid target inserted")
	}

	rec = testRecord(testJobID, testKey, 5)
	rec.Payload = nil
	err = st.Insert(t.Context(), rec)
	if err != nil {
		t.Fatalf("empty payload err = %v", err)
	}

	rec = testRecord("cccccccccccccccccccccccc", "idem-2", 5)
	rec.Payload = []byte(`{"x":"` + strings.Repeat("a", 262144) + `"}`)
	err = st.Insert(t.Context(), rec)
	if !errors.Is(err, persist.ErrTooLarge) {
		t.Fatalf("huge payload err = %v", err)
	}

	rec = testRecord("cccccccccccccccccccccccc", "idem-2", 5)
	rec.Payload = []byte(`{"n":`)
	err = st.Insert(t.Context(), rec)
	if !errors.Is(err, persist.ErrPayload) {
		t.Fatalf("truncated json err = %v", err)
	}

	rec = testRecord("cccccccccccccccccccccccc", "idem-2", 5)
	rec.Payload = []byte(`{"n":1,"n":2}`)
	err = st.Insert(t.Context(), rec)
	if !errors.Is(err, persist.ErrPayload) {
		t.Fatalf("duplicate json member err = %v, want ErrPayload", err)
	}

	rec = testRecord("cccccccccccccccccccccccc", "idem-2", 5)
	rec.Payload = []byte("{\"s\":\"\xff\"}")
	err = st.Insert(t.Context(), rec)
	if !errors.Is(err, persist.ErrPayload) {
		t.Fatalf("invalid utf8 json payload err = %v, want ErrPayload", err)
	}
}

func TestClaimExpiredLeaseSkip(t *testing.T) {
	t.Parallel()

	clk := newClock(t)
	st := newStore(t, clk, time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))
	mustClaim(t, st)

	clk.Add(2 * time.Second)

	_, err := st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: testWorker})
	if !errors.Is(err, persist.ErrNotRunning) {
		t.Fatalf("expired running Claim() err = %v, want ErrNotRunning", err)
	}
}

func TestDuplicateJobID(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))

	err := st.Insert(t.Context(), testRecord(testJobID, "idem-other", 5))
	if !errors.Is(err, persist.ErrDuplicateKey) {
		t.Fatalf("dup id err = %v", err)
	}
}

func TestOutcomeRecordsAttempts(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))

	out := mustClaim(t, st)
	_, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		Attempts: []domain.Attempt{{
			At:         testutil.BaseTime(),
			Outcome:    domain.OutcomeSuccess,
			Cycle:      0,
			Number:     1,
			DurationMS: 3,
			StatusCode: 200,
		}},
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Status:       domain.StatusSucceeded,
		AttemptsDone: 1,
	})
	if err != nil {
		t.Fatalf("CommitOutcome() err = %v", err)
	}

	got, err := st.Get(t.Context(), testJobID)
	if err != nil {
		t.Fatalf("Get() err = %v", err)
	}

	if len(got.Attempts) != 1 {
		t.Fatalf("Attempts len = %d, want 1", len(got.Attempts))
	}

	att := got.Attempts[0]
	if att.Outcome != string(domain.OutcomeSuccess) || att.Cycle != 0 || att.Number != 1 ||
		att.DurationMS != 3 || att.StatusCode != http.StatusOK {
		t.Fatalf("recorded attempt = %+v, want success cycle=0 number=1 duration=3 status=200", att)
	}
}

func TestCommitOutcomeEmptyFence(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, time.Second)

	_, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:     testJobID,
		Status: domain.StatusSucceeded,
	})
	if !errors.Is(err, persist.ErrStaleFence) {
		t.Fatalf("empty fence err = %v", err)
	}
}

func TestHexRejectsUppercase(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, time.Second)
	rec := testRecord("AAAAAAAAAAAAAAAAaaaaaaaa", testKey, 5)

	err := st.Insert(t.Context(), rec)
	if !errors.Is(err, persist.ErrInvalidID) {
		t.Fatalf("uppercase id err = %v", err)
	}
}

func TestListDead(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))

	items, err := st.ListDead(t.Context(), 10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(items) != 0 {
		t.Fatalf("empty dead list = %+v %v", items, err)
	}

	out := mustClaim(t, st)
	_, err = st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Status:       domain.StatusDead,
		AttemptsDone: 1,
		Cycle:        out.Cycle,
	})
	if err != nil {
		t.Fatal(err)
	}

	items, err = st.ListDead(t.Context(), 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(items) != 1 || items[0].ID != testJobID || items[0].Status != domain.StatusDead {
		t.Fatalf("list dead = %+v %v", items, err)
	}
}

func TestListDeadOrderAndClamp(t *testing.T) {
	t.Parallel()

	clk := newClock(t)
	st := newStore(t, clk, 30*time.Second)

	n := query.DefaultListLimit + 1
	newest := ""

	for i := range n {
		id := fmt.Sprintf("%024x", i+1)

		mustInsert(t, st, testRecord(id, fmt.Sprintf("idem-%d", i), 1))

		out, err := st.Claim(t.Context(), deliver.ClaimIn{ID: id, WorkerID: testWorker})
		if err != nil {
			t.Fatalf("Claim(%s) err = %v", id, err)
		}

		_, err = st.CommitOutcome(t.Context(), deliver.OutcomeIn{
			ID:           id,
			FenceToken:   out.FenceToken,
			Status:       domain.StatusDead,
			AttemptsDone: 1,
			Cycle:        out.Cycle,
		})
		if err != nil {
			t.Fatalf("dead %s err = %v", id, err)
		}

		newest = id
		clk.Add(time.Second)
	}

	items, err := st.ListDead(t.Context(), 100)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(items) != query.DefaultListLimit {
		t.Fatalf("ListDead(100) len=%d err=%v, want %d (AT-LIST-01)", len(items), err, query.DefaultListLimit)
	}

	if items[0].ID != newest || items[0].Status != domain.StatusDead {
		t.Fatalf("newest = %+v, want %s", items[0], newest)
	}

	if len(items[0].Payload) != 0 {
		t.Fatalf("summary leaked payload: %s", items[0].Payload)
	}

	oldest := fmt.Sprintf("%024x", 1)
	for _, item := range items {
		if item.ID == oldest {
			t.Fatal("oldest dead job survived clamp")
		}
	}

	one, err := st.ListDead(t.Context(), 1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(one) != 1 || one[0].ID != newest {
		t.Fatalf("ListDead(1) = %+v err=%v", one, err)
	}
}

func TestReplayResetsCountersAndHistory(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))
	out := mustClaim(t, st)

	_, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		Attempts: []domain.Attempt{{
			At:         testutil.BaseTime(),
			Error:      "gone",
			Outcome:    domain.OutcomeFailure,
			Cycle:      0,
			Number:     1,
			DurationMS: 2,
			StatusCode: 404,
		}},
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Status:       domain.StatusDead,
		AttemptsDone: 1,
		Cycle:        out.Cycle,
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = st.Replay(t.Context(), replay.Request{ID: testJobID, By: "ops"})
	if err != nil {
		t.Fatalf("Replay() err = %v", err)
	}

	got, err := st.Get(t.Context(), testJobID)
	if err != nil {
		t.Fatal(err)
	}

	if got.Status != domain.StatusQueued || got.Cycle != 1 || got.AttemptsDone != 0 || got.ReplayCount != 1 {
		t.Fatalf("after replay Get() = %+v", got)
	}

	if len(got.Attempts) != 1 {
		t.Fatalf("attempts len = %d, want 1 (retain journal)", len(got.Attempts))
	}

	if len(got.ReplayHistory) != 1 || got.ReplayHistory[0].FromCycle != 0 || got.ReplayHistory[0].ToCycle != 1 ||
		got.ReplayHistory[0].By != "ops" {
		t.Fatalf("replay_history = %+v", got.ReplayHistory)
	}

	existing, err := st.ByProducerKey(t.Context(), testKey)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if existing.DispatchStatus != "pending" || existing.Kind != "enqueue" ||
		existing.Queue != "jobs" || existing.Generation != 3 {
		t.Fatalf("ByProducerKey() = %+v err=%v", existing, err)
	}

	if _, err = st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: testWorker}); err != nil {
		t.Fatalf("Claim() after replay err = %v", err)
	}
}

func TestDeadOutcomeForcesDLQQueue(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))
	out := mustClaim(t, st)

	_, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Status:       domain.StatusDead,
		AttemptsDone: 1,
		Cycle:        out.Cycle,
	})
	if err != nil {
		t.Fatal(err)
	}

	existing, err := st.ByProducerKey(t.Context(), testKey)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if existing.Kind != "dlq" || existing.Queue != domain.QueueDLQ ||
		existing.DispatchStatus != "pending" {
		t.Fatalf("dead dispatch = %+v err=%v", existing, err)
	}
}

func TestHotStructLayoutZeroPadding(t *testing.T) {
	t.Parallel()

	types := [...]struct {
		typ      reflect.Type
		wantSize uintptr
	}{
		{typ: reflect.TypeFor[domain.Job](), wantSize: 128},
		{typ: reflect.TypeFor[domain.Attempt](), wantSize: 104},
		{typ: reflect.TypeFor[enqueue.Record](), wantSize: 112},
		{typ: reflect.TypeFor[query.Job](), wantSize: 216},
		{typ: reflect.TypeFor[deliver.ClaimOut](), wantSize: 168},
		{typ: reflect.TypeFor[deliver.OutcomeIn](), wantSize: 120},
		{typ: reflect.TypeFor[dispatch.Intent](), wantSize: 88},
	}

	for _, tc := range types {
		var sumFields uintptr

		for field := range tc.typ.Fields() {
			sumFields += field.Type.Size()
		}

		if tc.typ.Size() != sumFields {
			t.Fatalf(
				"%s has %d bytes of padding (size=%d, sumFields=%d)",
				tc.typ,
				tc.typ.Size()-sumFields,
				tc.typ.Size(),
				sumFields,
			)
		}

		if reflect.TypeFor[uintptr]().Size() == 8 && tc.typ.Size() != tc.wantSize {
			t.Fatalf("%s size = %d, want %d on 64-bit", tc.typ, tc.typ.Size(), tc.wantSize)
		}
	}
}
