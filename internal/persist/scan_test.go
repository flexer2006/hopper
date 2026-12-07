package persist_test

import (
	"errors"
	"testing"
	"time"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/testutil"
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
)

const (
	scanTestLease = 30 * time.Second
	secondJobID   = "cccccccccccccccccccccccc"
	secondKey     = "idem-2"
)

func newSeededStore(t *testing.T) (*testutil.FrozenClock, *persistmem.Store) {
	t.Helper()

	clk := newClock(t)
	st := newStore(t, clk, scanTestLease)
	mustInsert(t, st, testRecord(testJobID, testKey, 5))

	return clk, st
}

func TestListPendingAndPromoteDueRetry(t *testing.T) {
	t.Parallel()

	clk, st := newSeededStore(t)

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

	clk.Add(2 * time.Second)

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

	clk, st := newSeededStore(t)

	err := st.MarkPublished(t.Context(), testJobID, 1)
	if err != nil {
		t.Fatal(err)
	}

	early, err := st.ListDueHealing(t.Context(), scanTestLease, 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(early) != 0 {
		t.Fatalf("ListDueHealing() before age = %+v err=%v", early, err)
	}

	clk.Add(scanTestLease)

	due, err := st.ListDueHealing(t.Context(), scanTestLease, 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(due) != 1 || due[0].Generation != 1 {
		t.Fatalf("ListDueHealing() = %+v err=%v", due, err)
	}

	next, err := st.StartHealing(t.Context(), testJobID, 1, scanTestLease)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if next.Generation != 2 || next.Kind != dispatch.IntentEnqueue {
		t.Fatalf("StartHealing() = %+v err=%v", next, err)
	}

	_, err = st.StartHealing(t.Context(), testJobID, 1, scanTestLease)
	if !errors.Is(err, dispatch.ErrNotFound) {
		t.Fatalf("second heal err = %v", err)
	}
}

func TestListDueHealingSkipsPendingDispatch(t *testing.T) {
	t.Parallel()

	clk, st := newSeededStore(t)

	clk.Add(scanTestLease)

	due, err := st.ListDueHealing(t.Context(), scanTestLease, 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(due) != 0 {
		t.Fatalf("pending dispatch ListDueHealing = %+v err=%v", due, err)
	}
}

func TestStartHealingWrongGenerationWhileEligible(t *testing.T) {
	t.Parallel()

	clk, st := newSeededStore(t)

	err := st.MarkPublished(t.Context(), testJobID, 1)
	if err != nil {
		t.Fatal(err)
	}

	clk.Add(scanTestLease)

	_, err = st.StartHealing(t.Context(), testJobID, 2, scanTestLease)
	if !errors.Is(err, dispatch.ErrNotFound) {
		t.Fatalf("wrong gen heal err = %v, want ErrNotFound", err)
	}

	next, err := st.StartHealing(t.Context(), testJobID, 1, scanTestLease)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if next.Generation != 2 {
		t.Fatalf("correct gen StartHealing() = %+v err=%v", next, err)
	}
}

func TestListPendingClampsLimit(t *testing.T) {
	t.Parallel()

	_, st := newSeededStore(t)
	mustInsert(t, st, testRecord(secondJobID, secondKey, 5))

	for _, tc := range [...]struct{ limit, want int }{{1, 1}, {0, 2}, {4096, 2}} {
		got, err := st.ListPending(t.Context(), tc.limit)
		if err != nil {
			t.Fatalf("ListPending(%d) unexpected error: %v", tc.limit, err)
		}
		if len(got) != tc.want {
			t.Fatalf("ListPending(%d) = %+v, want len %d", tc.limit, got, tc.want)
		}
	}
}

func TestStartHealingSkipsFutureNotBefore(t *testing.T) {
	t.Parallel()

	clk, st := newSeededStore(t)

	out := mustClaim(t, st)
	testutil.CommitPublishedRetry(t, st, st, testJobID, out.FenceToken, 60, 2)

	clk.Add(scanTestLease)

	_, err := st.StartHealing(t.Context(), testJobID, 2, scanTestLease)
	if !errors.Is(err, dispatch.ErrNotFound) {
		t.Fatalf("heal future not_before err = %v", err)
	}
}

func TestMarkPublishedMissingMapsDispatchNotFound(t *testing.T) {
	t.Parallel()

	st := newStore(t, nil, scanTestLease)
	err := st.MarkPublished(t.Context(), "dddddddddddddddddddddddd", 1)
	if !errors.Is(err, dispatch.ErrNotFound) {
		t.Fatalf("MarkPublished missing err = %v, want dispatch.ErrNotFound", err)
	}
}

func TestListExpiredLeasesFakeClock(t *testing.T) {
	t.Parallel()

	clk, st := newSeededStore(t)
	mustInsert(t, st, testRecord(secondJobID, secondKey, 5))
	mustClaim(t, st)

	_, err := st.Claim(t.Context(), deliver.ClaimIn{ID: secondJobID, WorkerID: testWorker})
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

	clk.Add(31 * time.Second)

	for _, tc := range [...]struct{ limit, want int }{{8, 2}, {1, 1}, {0, 2}, {4096, 2}} {
		got, err := st.ListExpiredLeases(t.Context(), tc.limit)
		if err != nil {
			t.Fatalf("ListExpiredLeases(%d) unexpected error: %v", tc.limit, err)
		}
		if len(got) != tc.want {
			t.Fatalf("ListExpiredLeases(%d) = %v, want len %d", tc.limit, got, tc.want)
		}
	}
}

func TestListExpiredLeasesSkipsNonRunning(t *testing.T) {
	t.Parallel()

	clk, st := newSeededStore(t)
	mustInsert(t, st, testRecord(secondJobID, secondKey, 5))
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

	clk.Add(31 * time.Second)

	ids, err := st.ListExpiredLeases(t.Context(), 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(ids) != 0 {
		t.Fatalf("non-running ListExpiredLeases = %v err=%v", ids, err)
	}
}
