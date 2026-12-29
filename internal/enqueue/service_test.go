package enqueue_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
)

type stubPub struct{ err error }

type recIntents struct {
	err error
	got []dispatch.Intent
	mu  sync.Mutex
}

type failingInsertStore struct{ *persistmem.Store }

type okInsertStore struct{}

type staticExistingStore struct {
	*persistmem.Store

	existing enqueue.Existing
}

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func (s stubPub) Publish(_ context.Context, _ dispatch.Intent) error { return s.err }

func (p *recIntents) Publish(_ context.Context, in dispatch.Intent) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.got = append(p.got, in)

	return p.err
}

func (p *recIntents) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()

	return len(p.got)
}

func rec(key, hash, target string) enqueue.Record {
	enq := enqueue.Record{
		Payload:     []byte(`{"n":1}`),
		Target:      target,
		ProducerKey: key,
		RequestHash: hash,
		Type:        domain.TypeHTTPPost,
		MaxAttempts: 5,
	}

	return enq
}

func TestEnqueueInsertConfirm(t *testing.T) {
	t.Parallel()

	st := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, time.Second)
	svc := enqueue.NewService(st, stubPub{})

	out, err := svc.Enqueue(t.Context(), rec("k1", strings.Repeat("a", 64), "https://example.invalid/h"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !out.Accepted || out.ID == "" {
		t.Fatalf("out=%+v err=%v", out, err)
	}

	again, err := svc.Enqueue(t.Context(), rec("k1", strings.Repeat("a", 64), "https://example.invalid/h"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !again.Accepted || again.ID != out.ID {
		t.Fatalf("retry out=%+v err=%v", again, err)
	}
}

func TestEnqueueIdempotencyConflict(t *testing.T) {
	t.Parallel()

	st := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, time.Second)
	svc := enqueue.NewService(st, stubPub{})

	_, err := svc.Enqueue(t.Context(), rec("k1", strings.Repeat("a", 64), "https://example.invalid/h"))
	if err != nil {
		t.Fatal(err)
	}

	_, err = svc.Enqueue(t.Context(), rec("k1", strings.Repeat("b", 64), "https://example.invalid/h"))
	if !errors.Is(err, enqueue.ErrIdempotencyConflict) {
		t.Fatalf("err = %v", err)
	}
}

func TestEnqueueConfirmFail(t *testing.T) {
	t.Parallel()

	st := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, time.Second)
	svc := enqueue.NewService(st, stubPub{err: errors.New("nack")})

	out, err := svc.Enqueue(t.Context(), rec("k1", strings.Repeat("a", 64), "https://example.invalid/h"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.Accepted || out.ID == "" {
		t.Fatalf("out=%+v err=%v", out, err)
	}
}

func TestEnqueueRejects(t *testing.T) {
	t.Parallel()

	st := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, time.Second)
	svc := enqueue.NewService(st, stubPub{})

	_, err := svc.Enqueue(t.Context(), rec("", strings.Repeat("a", 64), "https://example.invalid/h"))
	if !errors.Is(err, enqueue.ErrInvalid) {
		t.Fatalf("empty key err = %v", err)
	}

	_, err = svc.Enqueue(t.Context(), rec("k", "", "https://example.invalid/h"))
	if !errors.Is(err, enqueue.ErrInvalid) {
		t.Fatalf("empty hash err = %v", err)
	}

	_, err = svc.Enqueue(t.Context(), rec("k", strings.Repeat("a", 64), "http://127.0.0.1/h"))
	if !errors.Is(err, domain.ErrInvalidTarget) {
		t.Fatalf("loopback err = %v", err)
	}

	big := rec("k", strings.Repeat("a", 64), "https://example.invalid/h")
	big.Payload = []byte(strings.Repeat("x", 1<<20))
	_, err = svc.Enqueue(t.Context(), big)
	if !errors.Is(err, enqueue.ErrTooLarge) {
		t.Fatalf("too large err = %v", err)
	}

	maxKey := strings.Repeat("k", 256)
	out, err := svc.Enqueue(t.Context(), rec(maxKey, strings.Repeat("a", 64), "https://example.invalid/h"))
	if err != nil || !out.Accepted {
		t.Fatalf("max key len 256 err=%v out=%+v", err, out)
	}

	_, err = svc.Enqueue(t.Context(), rec(maxKey+"x", strings.Repeat("a", 64), "https://example.invalid/h"))
	if !errors.Is(err, enqueue.ErrInvalid) {
		t.Fatalf("key len 257 err = %v, want ErrInvalid", err)
	}

	const (
		exactOverhead = 4096
		maxEstimate   = 1 << 20
	)
	target := "https://example.invalid/h"
	exactKey := "k-exact-size"
	exactPayloadLen := maxEstimate - exactOverhead - len(target) - len(exactKey)
	exactRec := rec(exactKey, strings.Repeat("d", 64), target)
	exactRec.Payload = []byte(strings.Repeat("p", exactPayloadLen))
	nopSvc := enqueue.NewService(&okInsertStore{}, stubPub{})
	if _, err = nopSvc.Enqueue(t.Context(), exactRec); err != nil {
		t.Fatalf("exact max estimate rejected: %v", err)
	}

	exactRec.Payload = append(exactRec.Payload, 'p')
	if _, err = nopSvc.Enqueue(t.Context(), exactRec); !errors.Is(err, enqueue.ErrTooLarge) {
		t.Fatalf("max estimate + 1 err = %v, want ErrTooLarge", err)
	}
}

func (*okInsertStore) Insert(_ context.Context, _ enqueue.Record) error { return nil }

func (*okInsertStore) ByProducerKey(_ context.Context, _ string) (enqueue.Existing, error) {
	return enqueue.Existing{}, nil
}

func TestEnqueueNilPublisher(t *testing.T) {
	t.Parallel()

	st := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, time.Second)
	svc := enqueue.NewService(st, nil)

	out, err := svc.Enqueue(t.Context(), rec("k1", strings.Repeat("a", 64), "https://example.invalid/h"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.Accepted {
		t.Fatalf("nil pub out=%+v err=%v", out, err)
	}
}

func TestEnqueueDuplicatePendingRetryDoesNotPublishJobs(t *testing.T) {
	t.Parallel()

	st := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, 30*time.Second)
	pub := new(recIntents)
	svc := enqueue.NewService(st, pub)

	first, err := svc.Enqueue(t.Context(), rec("k1", strings.Repeat("a", 64), "https://example.invalid/h"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !first.Accepted {
		t.Fatalf("first out=%+v err=%v", first, err)
	}

	claimed, err := st.Claim(t.Context(), deliver.ClaimIn{ID: first.ID, WorkerID: "w1"})
	if err != nil {
		t.Fatal(err)
	}

	_, err = st.CommitOutcome(t.Context(), deliver.OutcomeIn{
		ID:           first.ID,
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

	before := pub.count()
	again, err := svc.Enqueue(t.Context(), rec("k1", strings.Repeat("a", 64), "https://example.invalid/h"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !again.Accepted || again.ID != first.ID {
		t.Fatalf("retry out=%+v err=%v", again, err)
	}

	if pub.count() != before {
		t.Fatalf("pending retry published n=%d before=%d", pub.count(), before)
	}
}

func TestEnqueuePendingConfirmRetryAfterFail(t *testing.T) {
	t.Parallel()

	st := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, time.Second)
	pub := &recIntents{err: errors.New("nack")}
	svc := enqueue.NewService(st, pub)

	first, err := svc.Enqueue(t.Context(), rec("k1", strings.Repeat("a", 64), "https://example.invalid/h"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if first.Accepted || first.ID == "" {
		t.Fatalf("first out=%+v err=%v", first, err)
	}

	if pub.count() != 1 {
		t.Fatalf("failed confirm publishes = %d", pub.count())
	}

	pub.err = nil

	again, err := svc.Enqueue(t.Context(), rec("k1", strings.Repeat("a", 64), "https://example.invalid/h"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !again.Accepted || again.ID != first.ID {
		t.Fatalf("retry out=%+v err=%v", again, err)
	}

	if pub.count() != 2 {
		t.Fatalf("re-confirm publishes = %d, want 2", pub.count())
	}
}

func TestEnqueuePublishedShortCircuit(t *testing.T) {
	t.Parallel()

	st := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, time.Second)
	pub := new(recIntents)
	svc := enqueue.NewService(st, pub)

	first, err := svc.Enqueue(t.Context(), rec("k1", strings.Repeat("a", 64), "https://example.invalid/h"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !first.Accepted {
		t.Fatalf("first out=%+v err=%v", first, err)
	}

	err = st.MarkPublished(t.Context(), first.ID, 1)
	if err != nil {
		t.Fatal(err)
	}

	before := pub.count()
	again, err := svc.Enqueue(t.Context(), rec("k1", strings.Repeat("a", 64), "https://example.invalid/h"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !again.Accepted || again.ID != first.ID {
		t.Fatalf("published retry out=%+v err=%v", again, err)
	}

	if pub.count() != before {
		t.Fatalf("published short-circuit published n=%d before=%d", pub.count(), before)
	}
}

func (failingInsertStore) Insert(_ context.Context, _ enqueue.Record) error {
	return errors.New("mongo write failed")
}

func TestEnqueueInsertFailureSurfacesError(t *testing.T) {
	t.Parallel()

	st := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, time.Second)
	svc := enqueue.NewService(failingInsertStore{Store: st}, stubPub{})

	_, err := svc.Enqueue(t.Context(), rec("k-fail", strings.Repeat("a", 64), "https://example.invalid/h"))
	if err == nil {
		t.Fatal("expected insert error")
	}
}

func (*staticExistingStore) Insert(_ context.Context, _ enqueue.Record) error {
	return enqueue.ErrDuplicateKey
}

func (s *staticExistingStore) ByProducerKey(_ context.Context, _ string) (enqueue.Existing, error) {
	return s.existing, nil
}

func TestEnqueueDuplicateProgressedJobsShortCircuit(t *testing.T) {
	t.Parallel()

	hash := strings.Repeat("a", 64)
	cases := [...]struct {
		name     string
		existing enqueue.Existing
	}{
		{
			name: "dead with pending dlq intent",
			existing: enqueue.Existing{
				ID:             "aaaaaaaaaaaaaaaaaaaaaaaa",
				RequestHash:    hash,
				DispatchStatus: dispatch.StatusPending,
				Queue:          domain.QueueDLQ,
				Kind:           dispatch.IntentDLQ,
				Status:         domain.StatusDead,
				Generation:     2,
			},
		},
		{
			name: "running with pending initial dispatch",
			existing: enqueue.Existing{
				ID:             "aaaaaaaaaaaaaaaaaaaaaaaa",
				RequestHash:    hash,
				DispatchStatus: dispatch.StatusPending,
				Queue:          domain.QueueJobs,
				Kind:           dispatch.IntentEnqueue,
				Status:         domain.StatusRunning,
				Generation:     1,
			},
		},
		{
			name: "succeeded with pending dispatch",
			existing: enqueue.Existing{
				ID:             "aaaaaaaaaaaaaaaaaaaaaaaa",
				RequestHash:    hash,
				DispatchStatus: dispatch.StatusPending,
				Queue:          domain.QueueJobs,
				Kind:           dispatch.IntentEnqueue,
				Status:         domain.StatusSucceeded,
				Generation:     1,
			},
		},
		{
			name: "queued generation > 1 with pending dispatch",
			existing: enqueue.Existing{
				ID:             "aaaaaaaaaaaaaaaaaaaaaaaa",
				RequestHash:    hash,
				DispatchStatus: dispatch.StatusPending,
				Queue:          domain.QueueJobs,
				Kind:           dispatch.IntentEnqueue,
				Status:         domain.StatusQueued,
				Generation:     2,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			pub := &recIntents{err: errors.New("broker down")}
			svc := enqueue.NewService(&staticExistingStore{existing: tc.existing}, pub)

			out, err := svc.Enqueue(t.Context(), rec("k1", hash, "https://example.invalid/h"))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !out.Accepted || out.ID != tc.existing.ID {
				t.Fatalf("Enqueue() = %+v err=%v, want Accepted=true", out, err)
			}

			if pub.count() != 0 {
				t.Fatalf("published %d intents, want 0", pub.count())
			}
		})
	}
}

func TestEnqueueConcurrentDuplicateKeyATIDEM06(t *testing.T) {
	t.Parallel()

	st := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, time.Second)
	svc := enqueue.NewService(st, stubPub{})

	const workers = 16

	var wg sync.WaitGroup

	results := make([]enqueue.Result, workers)
	errs := make([]error, workers)
	hash := strings.Repeat("c", 64)

	for i := range workers {
		wg.Go(func() {
			results[i], errs[i] = svc.Enqueue(t.Context(), rec("concurrent-key", hash, "https://example.invalid/h"))
		})
	}

	wg.Wait()

	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("unexpected error: %v", errs[i])
		}
		if !results[i].Accepted || results[i].ID == "" || results[i].ID != results[0].ID {
			t.Fatalf("worker %d res=%+v err=%v want id=%q", i, results[i], errs[i], results[0].ID)
		}
	}
}
