package testutil

import (
	"fmt"
	"testing"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
)

func CommitPublishedRetry(
	tb testing.TB,
	jobs deliver.Jobs,
	outbox dispatch.Jobs,
	id, fence string,
	delaySec, gen int,
) {
	tb.Helper()

	_, err := jobs.CommitOutcome(tb.Context(), deliver.OutcomeIn{
		ID:           id,
		FenceToken:   fence,
		Queue:        fmt.Sprintf("jobs.delay.%ds", delaySec),
		Status:       domain.StatusQueued,
		DelaySeconds: delaySec,
		AttemptsDone: 1,
	})
	if err != nil {
		tb.Fatal(err)
	}

	err = outbox.MarkPublished(tb.Context(), id, gen)
	if err != nil {
		tb.Fatal(err)
	}
}
