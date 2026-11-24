package persist_test

import (
	"errors"
	"testing"
	"time"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/testutil"
)

func TestListPendingAndPromoteDueRetry(t *testing.T) {
	t.Parallel()

	clk := newClock(t)
	st := newStore(t, clk, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))

	pending, err := st.ListPending(t.Context(), 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(pending) != 1 || pending[0].Generation != 1 {
		t.Fatalf("ListPending() = %+v err=%v", pending, err)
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
		t.Fatal(err)
	}

	clk.add(2 * time.Second)

	next, err := st.PromoteDueRetry(t.Context(), testJobID, 2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if next.Kind != dispatch.IntentEnqueue || next.Queue != "jobs" || next.Generation != 3 {
		t.Fatalf("PromoteDueRetry() = %+v err=%v", next, err)
	}

	_, err = st.PromoteDueRetry(t.Context(), testJobID, 2)
	if !errors.Is(err, dispatch.ErrNotFound) {
		t.Fatalf("second promote err = %v", err)
	}
}

func TestListDueHealingAndStartHealing(t *testing.T) {
	t.Parallel()

	clk := newClock(t)
	st := newStore(t, clk, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))

	err := st.MarkPublished(t.Context(), testJobID, 1)
	if err != nil {
		t.Fatal(err)
	}

	early, err := st.ListDueHealing(t.Context(), 30*time.Second, 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(early) != 0 {
		t.Fatalf("ListDueHealing() before age = %+v err=%v", early, err)
	}

	clk.add(30 * time.Second)

	due, err := st.ListDueHealing(t.Context(), 30*time.Second, 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(due) != 1 || due[0].Generation != 1 {
		t.Fatalf("ListDueHealing() = %+v err=%v", due, err)
	}

	next, err := st.StartHealing(t.Context(), testJobID, 1, 30*time.Second)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if next.Generation != 2 || next.Kind != dispatch.IntentEnqueue {
		t.Fatalf("StartHealing() = %+v err=%v", next, err)
	}

	_, err = st.StartHealing(t.Context(), testJobID, 1, 30*time.Second)
	if !errors.Is(err, dispatch.ErrNotFound) {
		t.Fatalf("second heal err = %v", err)
	}
}

func TestListDueHealingSkipsPendingDispatch(t *testing.T) {
	t.Parallel()

	clk := newClock(t)
	st := newStore(t, clk, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))

	clk.add(30 * time.Second)

	due, err := st.ListDueHealing(t.Context(), 30*time.Second, 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(due) != 0 {
		t.Fatalf("pending dispatch ListDueHealing = %+v err=%v", due, err)
	}
}

func TestStartHealingWrongGenerationWhileEligible(t *testing.T) {
	t.Parallel()

	clk := newClock(t)
	st := newStore(t, clk, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))

	err := st.MarkPublished(t.Context(), testJobID, 1)
	if err != nil {
		t.Fatal(err)
	}

	clk.add(30 * time.Second)

	_, err = st.StartHealing(t.Context(), testJobID, 2, 30*time.Second)
	if !errors.Is(err, dispatch.ErrNotFound) {
		t.Fatalf("wrong gen heal err = %v, want ErrNotFound", err)
	}

	next, err := st.StartHealing(t.Context(), testJobID, 1, 30*time.Second)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if next.Generation != 2 {
		t.Fatalf("correct gen StartHealing() = %+v err=%v", next, err)
	}
}

func TestListPendingClampsLimit(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))
	mustInsert(t, st, testRecord("cccccccccccccccccccccccc", "idem-2", 5))

	got, err := st.ListPending(t.Context(), 1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("ListPending(1) = %+v err=%v", got, err)
	}

	got, err = st.ListPending(t.Context(), 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("ListPending(0) = %+v err=%v", got, err)
	}

	got, err = st.ListPending(t.Context(), 4096)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("ListPending(4096) = %+v err=%v", got, err)
	}
}

func TestStartHealingSkipsFutureNotBefore(t *testing.T) {
	t.Parallel()

	clk := newClock(t)
	st := newStore(t, clk, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))

	out := mustClaim(t, st)
	testutil.CommitPublishedRetry(t, st, st, testJobID, out.FenceToken, 60, 2)

	clk.add(30 * time.Second)

	_, err := st.StartHealing(t.Context(), testJobID, 2, 30*time.Second)
	if !errors.Is(err, dispatch.ErrNotFound) {
		t.Fatalf("heal future not_before err = %v", err)
	}
}

func TestMarkPublishedMissingMapsDispatchNotFound(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, 30*time.Second)
	err := st.MarkPublished(t.Context(), "dddddddddddddddddddddddd", 1)
	if !errors.Is(err, dispatch.ErrNotFound) {
		t.Fatalf("MarkPublished missing err = %v, want dispatch.ErrNotFound", err)
	}
}

func TestListExpiredLeasesFakeClock(t *testing.T) {
	t.Parallel()

	clk := newClock(t)
	st := newStore(t, clk, 30*time.Second)
	const secondID = "cccccccccccccccccccccccc"

	mustInsert(t, st, testRecord(testJobID, testKey, 5))
	mustInsert(t, st, testRecord(secondID, "idem-2", 5))
	mustClaim(t, st)

	_, err := st.Claim(t.Context(), deliver.ClaimIn{ID: secondID, WorkerID: testWorker})
	if err != nil {
		t.Fatal(err)
	}

	ids, err := st.ListExpiredLeases(t.Context(), 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(ids) != 0 {
		t.Fatalf("unexpired ListExpiredLeases = %v err=%v", ids, err)
	}

	clk.add(31 * time.Second)

	ids, err = st.ListExpiredLeases(t.Context(), 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(ids) != 2 {
		t.Fatalf("expired ListExpiredLeases = %v err=%v", ids, err)
	}

	ids, err = st.ListExpiredLeases(t.Context(), 1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(ids) != 1 {
		t.Fatalf("clamped ListExpiredLeases = %v err=%v", ids, err)
	}

	ids, err = st.ListExpiredLeases(t.Context(), 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(ids) != 2 {
		t.Fatalf("default-limit ListExpiredLeases = %v err=%v", ids, err)
	}

	ids, err = st.ListExpiredLeases(t.Context(), 4096)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(ids) != 2 {
		t.Fatalf("max-clamp ListExpiredLeases = %v err=%v", ids, err)
	}
}

func TestListExpiredLeasesSkipsNonRunning(t *testing.T) {
	t.Parallel()

	clk := newClock(t)
	st := newStore(t, clk, 30*time.Second)

	mustInsert(t, st, testRecord(testJobID, testKey, 5))
	mustInsert(t, st, testRecord("cccccccccccccccccccccccc", "idem-2", 5))
	out := mustClaim(t, st)

	_, err := st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           testJobID,
		FenceToken:   out.FenceToken,
		Queue:        "jobs",
		Status:       domain.StatusSucceeded,
		AttemptsDone: 1,
		Cycle:        out.Cycle,
	})
	if err != nil {
		t.Fatal(err)
	}

	clk.add(31 * time.Second)

	ids, err := st.ListExpiredLeases(t.Context(), 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(ids) != 0 {
		t.Fatalf("non-running ListExpiredLeases = %v err=%v", ids, err)
	}
}
