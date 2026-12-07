package dispatch_test

import (
	"testing"
	"time"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/testutil"
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
)

func seededClock(t *testing.T) (*persistmem.Store, *testutil.FrozenClock) {
	t.Helper()

	clk := newClock()
	st := persistmem.New(clk.Now, 30*time.Second)
	err := st.Insert(t.Context(), testRecord())
	if err != nil {
		t.Fatal(err)
	}

	return st, clk
}

func seededStore(t *testing.T) *persistmem.Store {
	t.Helper()

	st, _ := seededClock(t)

	return st
}

func claimedJob(t *testing.T) (*persistmem.Store, *testutil.FrozenClock, deliver.ClaimOut) {
	t.Helper()

	st, clk := seededClock(t)
	out, err := st.Claim(t.Context(), deliver.ClaimIn{ID: testJobID, WorkerID: testWorker})
	if err != nil {
		t.Fatal(err)
	}

	return st, clk, out
}
