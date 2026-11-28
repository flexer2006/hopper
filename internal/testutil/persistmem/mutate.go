package persistmem

import (
	"slices"
	"time"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/persist"
)

type jobDoc struct {
	Attempts        []attemptDoc
	DispatchHistory []dispatchDoc
	ReplayHistory   []replayDoc
	Payload         []byte
	persist.JobBase //nolint:embeddedstructfieldcheck // fieldalignment requires optimal order
}

type attemptDoc struct {
	At           time.Time
	Error        string
	Outcome      string
	FailureClass string
	Cycle        int
	Number       int
	DurationMS   int
	StatusCode   int
}

type dispatchDoc = persist.DispatchDoc

type replayDoc struct {
	At        time.Time
	By        string
	FromCycle int
	ToCycle   int
}

func isDue(doc *jobDoc, now time.Time) bool {
	if doc.NotBefore == nil {
		return true
	}

	return !doc.NotBefore.After(now)
}

func underStartCap(doc *jobDoc) bool {
	return doc.DeliveryStarts < doc.MaxAttempts+domain.DeliveryStartsSlack
}

func leaseExpired(doc *jobDoc, now time.Time) bool {
	if doc.Status != string(domain.StatusRunning) {
		return false
	}

	if doc.ClaimExpiresAt == nil {
		return true
	}

	return doc.ClaimExpiresAt.Before(now)
}

func rotateDispatch(doc *jobDoc, next dispatchDoc) {
	prev := doc.Dispatch
	hist := slices.Concat([]dispatchDoc{prev}, doc.DispatchHistory)

	if len(hist) > dispatchHistoryCap {
		hist = hist[:dispatchHistoryCap]
	}

	doc.DispatchHistory = hist
	doc.Dispatch = next
}

func applyClaim(doc *jobDoc, now time.Time, lease time.Duration, fence, worker string) {
	expires := now.Add(lease)

	doc.Status = string(domain.StatusRunning)
	doc.FenceToken = fence
	doc.ClaimedBy = worker
	doc.ClaimExpiresAt = &expires
	doc.DeliveryStarts++
	doc.UpdatedAt = now
}

func applyCapDead(doc *jobDoc, now time.Time) {
	next := dispatchDoc{
		CreatedAt:   now,
		PublishedAt: nil,
		NotBefore:   nil,
		Intent:      dispatch.IntentDLQ,
		Queue:       domain.QueueDLQ,
		Status:      dispatch.StatusPending,
		Generation:  doc.Dispatch.Generation + 1,
		Cycle:       doc.Cycle,
		Attempt:     0,
	}

	rotateDispatch(doc, next)

	doc.Status = string(domain.StatusDead)
	doc.NotBefore = nil
	doc.FenceToken = ""
	doc.ClaimedBy = ""
	doc.ClaimExpiresAt = nil
	doc.UpdatedAt = now
}

func applyOutcome(doc *jobDoc, now time.Time, in deliver.OutcomeIn) {
	switch in.Status {
	case domain.StatusSucceeded, domain.StatusQueued, domain.StatusDead:
	default:
		return
	}

	doc.Attempts = append(doc.Attempts, mapAttempts(in.Attempts)...)
	doc.AttemptsDone = in.AttemptsDone
	doc.Status = string(in.Status)
	doc.FenceToken = ""
	doc.ClaimedBy = ""
	doc.ClaimExpiresAt = nil
	doc.UpdatedAt = now

	if in.Status == domain.StatusSucceeded {
		doc.NotBefore = nil

		if doc.Dispatch.Status == dispatch.StatusPending {
			published := now
			doc.Dispatch.Status = dispatch.StatusPublished
			doc.Dispatch.PublishedAt = &published
		}

		return
	}

	intent := dispatch.IntentRetry
	queue := in.Queue

	if in.Status == domain.StatusDead {
		intent = dispatch.IntentDLQ
		queue = domain.QueueDLQ
	}

	if queue == "" {
		queue = domain.QueueJobs
	}

	next := dispatchDoc{
		CreatedAt:   now,
		PublishedAt: nil,
		NotBefore:   nil,
		Intent:      intent,
		Queue:       queue,
		Status:      dispatch.StatusPending,
		Generation:  doc.Dispatch.Generation + 1,
		Cycle:       doc.Cycle,
		Attempt:     in.AttemptsDone,
	}

	if in.DelaySeconds > 0 {
		due := now.Add(time.Duration(in.DelaySeconds) * time.Second)
		doc.NotBefore = &due
		next.NotBefore = &due
	} else {
		doc.NotBefore = nil
	}

	rotateDispatch(doc, next)
}

func applyEnqueuePending(doc *jobDoc, now time.Time) {
	next := dispatchDoc{
		CreatedAt:   now,
		PublishedAt: nil,
		NotBefore:   nil,
		Intent:      dispatch.IntentEnqueue,
		Queue:       domain.QueueJobs,
		Status:      dispatch.StatusPending,
		Generation:  doc.Dispatch.Generation + 1,
		Cycle:       doc.Cycle,
		Attempt:     0,
	}

	rotateDispatch(doc, next)
	doc.NotBefore = nil
	doc.UpdatedAt = now
}

func applyLeaseRecover(doc *jobDoc, now time.Time) {
	applyEnqueuePending(doc, now)

	doc.Status = string(domain.StatusQueued)
	doc.FenceToken = ""
	doc.ClaimedBy = ""
	doc.ClaimExpiresAt = nil
}

func healingEligible(doc *jobDoc, now time.Time, age time.Duration) bool {
	if doc.Status != string(domain.StatusQueued) || !isDue(doc, now) {
		return false
	}

	if doc.Dispatch.Status != dispatch.StatusPublished {
		return false
	}

	if doc.Dispatch.PublishedAt == nil {
		return true
	}

	return !doc.Dispatch.PublishedAt.After(now.Add(-age))
}

func applyReplay(doc *jobDoc, now time.Time, by string) {
	from := doc.Cycle

	next := dispatchDoc{
		CreatedAt:   now,
		PublishedAt: nil,
		NotBefore:   nil,
		Intent:      dispatch.IntentEnqueue,
		Queue:       domain.QueueJobs,
		Status:      dispatch.StatusPending,
		Generation:  doc.Dispatch.Generation + 1,
		Cycle:       from + 1,
		Attempt:     0,
	}

	rotateDispatch(doc, next)

	hist := slices.Concat(
		[]replayDoc{{At: now, By: by, FromCycle: from, ToCycle: from + 1}},
		doc.ReplayHistory,
	)

	if len(hist) > replayHistoryCap {
		hist = hist[:replayHistoryCap]
	}

	doc.ReplayHistory = hist
	doc.Cycle = from + 1
	doc.AttemptsDone = 0
	doc.DeliveryStarts = 0
	doc.ReplayCount++
	doc.Status = string(domain.StatusQueued)
	doc.NotBefore = nil
	doc.FenceToken = ""
	doc.ClaimedBy = ""
	doc.ClaimExpiresAt = nil
	doc.UpdatedAt = now
}

func applyMarkPublished(doc *jobDoc, now time.Time) {
	published := now

	doc.Dispatch.Status = dispatch.StatusPublished
	doc.Dispatch.PublishedAt = &published
	doc.UpdatedAt = now
}

func classifySkip(doc *jobDoc, now time.Time) error {
	switch domain.Status(doc.Status) {
	case domain.StatusSucceeded, domain.StatusDead:
		return persist.ErrTerminal

	case domain.StatusRunning:
		if doc.ClaimExpiresAt != nil && !doc.ClaimExpiresAt.Before(now) {
			return persist.ErrLeaseHeld
		}

		return persist.ErrNotRunning

	case domain.StatusQueued:
		if !isDue(doc, now) {
			return persist.ErrNotDue
		}

		return persist.ErrClaimConflict

	default:
		return persist.ErrNotFound
	}
}
