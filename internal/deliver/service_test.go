package deliver_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
)

type fakeJobs struct {
	claimErr     error
	commitErr    error
	commitFn     func(context.Context, deliver.OutcomeIn) (dispatch.Intent, error)
	commitIntent dispatch.Intent
	claims       []deliver.ClaimIn
	commits      []deliver.OutcomeIn
	claimOut     deliver.ClaimOut
	mu           sync.Mutex
}

type fakeHTTP struct {
	err   error
	reqs  []deliver.HTTPRequest
	res   deliver.HTTPResult
	calls int
}

type fakePub struct {
	err     error
	intents []dispatch.Intent
}

type deadlinePub struct{ seen *bool }

const testJobID = "aaaaaaaaaaaaaaaaaaaaaaaa"

func (f *fakeJobs) Claim(_ context.Context, in deliver.ClaimIn) (deliver.ClaimOut, error) {
	f.mu.Lock()
	f.claims = append(f.claims, in)
	f.mu.Unlock()

	if f.claimErr != nil {
		return f.claimOut, f.claimErr
	}

	return f.claimOut, nil
}

func (f *fakeJobs) CommitOutcome(ctx context.Context, in deliver.OutcomeIn) (dispatch.Intent, error) {
	f.mu.Lock()
	f.commits = append(f.commits, in)
	f.mu.Unlock()

	if f.commitFn != nil {
		return f.commitFn(ctx, in)
	}

	return f.commitIntent, f.commitErr
}

func (h *fakeHTTP) Post(_ context.Context, req deliver.HTTPRequest) (deliver.HTTPResult, error) {
	h.calls++
	h.reqs = append(h.reqs, req)

	return h.res, h.err
}

func (p *fakePub) Publish(_ context.Context, in dispatch.Intent) error {
	p.intents = append(p.intents, in)

	return p.err
}

func baseClaimOut() deliver.ClaimOut {
	return deliver.ClaimOut{
		Payload:     []byte(`{"ok":true}`),
		Target:      "https://example.com/hook",
		FenceToken:  "fence-1",
		ID:          testJobID,
		Status:      domain.StatusRunning,
		Cycle:       0,
		Attempt:     1,
		MaxAttempts: 5,
	}
}

func TestServiceUnconfigured(t *testing.T) {
	t.Parallel()

	var nilSvc *deliver.Service
	if _, err := nilSvc.Deliver(t.Context(), testJobID); !errors.Is(err, deliver.ErrUnconfigured) {
		t.Fatalf("nil service err = %v", err)
	}

	svc := deliver.NewService(nil, &fakeHTTP{}, nil, nil, deliver.Config{})
	if _, err := svc.Deliver(t.Context(), testJobID); !errors.Is(err, deliver.ErrUnconfigured) {
		t.Fatalf("nil jobs err = %v", err)
	}

	noHTTP := deliver.NewService(&fakeJobs{}, nil, nil, nil, deliver.Config{})
	if _, err := noHTTP.Deliver(t.Context(), testJobID); !errors.Is(err, deliver.ErrUnconfigured) {
		t.Fatalf("nil http err = %v", err)
	}
}

func TestServiceDeliverOutcomes(t *testing.T) {
	t.Parallel()

	now := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)

	t.Run("200 success", func(t *testing.T) {
		t.Parallel()

		jobs := &fakeJobs{claimOut: baseClaimOut()}
		client := &fakeHTTP{res: deliver.HTTPResult{StatusCode: http.StatusOK, BytesRead: 2}}
		pub := &fakePub{}
		svc := deliver.NewService(jobs, client, pub, nil, deliver.Config{
			Now:      func() time.Time { return now },
			WorkerID: "w1",
		})

		res, err := svc.Deliver(t.Context(), testJobID)
		if err != nil {
			t.Fatalf("Deliver() err = %v", err)
		}

		if res.Outcome != "success" || res.Skipped || res.Attempt != 1 {
			t.Fatalf("res = %+v", res)
		}

		if len(jobs.claims) != 1 || jobs.claims[0].WorkerID != "w1" {
			t.Fatalf("claims = %+v", jobs.claims)
		}

		if len(jobs.commits) != 1 || jobs.commits[0].Status != domain.StatusSucceeded {
			t.Fatalf("commits = %+v", jobs.commits)
		}
	})

	t.Run("200 with ErrBodyLimit succeeds without re-POST", func(t *testing.T) {
		t.Parallel()

		jobs := &fakeJobs{claimOut: baseClaimOut()}
		client := &fakeHTTP{
			res: deliver.HTTPResult{
				StatusCode: http.StatusOK,
				BytesRead:  1 << 20,
				Truncated:  true,
				BodyErr:    deliver.ErrBodyLimit,
			},
		}
		svc := deliver.NewService(jobs, client, nil, nil, deliver.Config{})

		res, err := svc.Deliver(t.Context(), testJobID)
		if err != nil {
			t.Fatalf("Deliver() err = %v", err)
		}

		if res.Outcome != "success" || len(jobs.commits) != 1 || jobs.commits[0].Status != domain.StatusSucceeded {
			t.Fatalf("res=%+v commits=%+v", res, jobs.commits)
		}
	})

	t.Run("404 with ErrBodyLimit is terminal_http fail-fast", func(t *testing.T) {
		t.Parallel()

		jobs := &fakeJobs{claimOut: baseClaimOut()}
		client := &fakeHTTP{
			res: deliver.HTTPResult{
				StatusCode: http.StatusNotFound,
				BytesRead:  1 << 20,
				Truncated:  true,
				BodyErr:    deliver.ErrBodyLimit,
			},
		}
		svc := deliver.NewService(jobs, client, nil, nil, deliver.Config{})

		res, err := svc.Deliver(t.Context(), testJobID)
		if err != nil {
			t.Fatalf("Deliver() err = %v", err)
		}

		if res.Outcome != string(domain.ClassTerminalHTTP) {
			t.Fatalf("outcome = %q, want terminal_http", res.Outcome)
		}

		c := jobs.commits[0]
		if c.Status != domain.StatusDead || c.Queue != domain.QueueDLQ ||
			!strings.Contains(c.Attempts[0].Error, "404") || !strings.Contains(c.Attempts[0].Error, "1 MiB") {
			t.Fatalf("commit = %+v", c)
		}
	})

	t.Run("503 retryable routes to delay queue", func(t *testing.T) {
		t.Parallel()

		jobs := &fakeJobs{claimOut: baseClaimOut()}
		client := &fakeHTTP{
			res: deliver.HTTPResult{StatusCode: http.StatusServiceUnavailable},
		}
		svc := deliver.NewService(jobs, client, nil, nil, deliver.Config{})

		res, err := svc.Deliver(t.Context(), testJobID)
		if err != nil {
			t.Fatalf("Deliver() err = %v", err)
		}

		if res.Outcome != string(domain.ClassRetryable) {
			t.Fatalf("outcome = %q", res.Outcome)
		}

		c := jobs.commits[0]
		if c.Status != domain.StatusQueued || c.Queue != "jobs.delay.1s" || c.DelaySeconds != 1 {
			t.Fatalf("commit = %+v", c)
		}
	})

	t.Run("transport error routes to delay queue", func(t *testing.T) {
		t.Parallel()

		jobs := &fakeJobs{claimOut: baseClaimOut()}
		client := &fakeHTTP{
			res: deliver.HTTPResult{StatusCode: http.StatusServiceUnavailable},
			err: io.ErrUnexpectedEOF,
		}
		svc := deliver.NewService(jobs, client, nil, nil, deliver.Config{})

		res, err := svc.Deliver(t.Context(), testJobID)
		if err != nil {
			t.Fatalf("Deliver() err = %v", err)
		}

		if res.Outcome != string(domain.ClassRetryable) {
			t.Fatalf("outcome = %q", res.Outcome)
		}

		c := jobs.commits[0]
		if c.Status != domain.StatusQueued || c.Queue != "jobs.delay.1s" || c.DelaySeconds != 1 ||
			c.Attempts[0].StatusCode != 0 {
			t.Fatalf("commit = %+v", c)
		}
	})

	t.Run("malformed payload class is non_retryable_local", func(t *testing.T) {
		t.Parallel()

		jobs := &fakeJobs{claimOut: baseClaimOut()}
		client := &fakeHTTP{err: deliver.ErrMalformedPayload}
		svc := deliver.NewService(jobs, client, nil, nil, deliver.Config{})

		res, err := svc.Deliver(t.Context(), testJobID)
		if err != nil {
			t.Fatalf("Deliver() err = %v", err)
		}

		if res.Outcome != string(domain.ClassNonRetryableLocal) || jobs.commits[0].Status != domain.StatusDead {
			t.Fatalf("res=%+v commit=%+v", res, jobs.commits[0])
		}
	})
}

func TestServiceClaimSkipAndErrors(t *testing.T) {
	t.Parallel()

	for _, skipErr := range [...]error{
		domain.ErrDeliveryCap,
		deliver.ErrNotDue,
		deliver.ErrLeaseHeld,
		deliver.ErrTerminal,
		deliver.ErrNotRunning,
		deliver.ErrClaimLost,
	} {
		jobs := &fakeJobs{claimErr: skipErr}
		client := &fakeHTTP{}
		svc := deliver.NewService(jobs, client, nil, nil, deliver.Config{})

		res, err := svc.Deliver(t.Context(), testJobID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !res.Skipped || client.calls != 0 {
			t.Fatalf("%v: res=%+v err=%v calls=%d", skipErr, res, err, client.calls)
		}
	}

	jobs := &fakeJobs{claimErr: domain.ErrNotFound}
	client := &fakeHTTP{}
	svc := deliver.NewService(jobs, client, nil, nil, deliver.Config{})
	if _, err := svc.Deliver(t.Context(), testJobID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("not found err = %v", err)
	}

	alreadyDone := baseClaimOut()
	alreadyDone.Attempts = []domain.Attempt{{
		Cycle:      0,
		Number:     1,
		Outcome:    domain.OutcomeSuccess,
		StatusCode: http.StatusOK,
	}}
	svcDone := deliver.NewService(&fakeJobs{claimOut: alreadyDone}, client, nil, nil, deliver.Config{})
	res, err := svcDone.Deliver(t.Context(), testJobID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.Skipped || res.Outcome != "skip_http" || client.calls != 0 {
		t.Fatalf("skip_http = %+v err=%v calls=%d", res, err, client.calls)
	}
}

func TestServiceCommitErrorAndTimeout(t *testing.T) {
	t.Parallel()

	var sawDeadline bool
	jobs := &fakeJobs{
		claimOut: baseClaimOut(),
		commitFn: func(ctx context.Context, _ deliver.OutcomeIn) (dispatch.Intent, error) {
			_, sawDeadline = ctx.Deadline()

			return dispatch.Intent{}, errors.New("mongo down")
		},
	}
	svc := deliver.NewService(
		jobs,
		&fakeHTTP{res: deliver.HTTPResult{StatusCode: http.StatusOK}},
		nil,
		nil,
		deliver.Config{OutcomeTimeout: time.Second},
	)
	_, err := svc.Deliver(t.Context(), testJobID)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !sawDeadline {
		t.Fatalf("err=%v sawDeadline=%v", err, sawDeadline)
	}
}

func TestServicePublishIntent(t *testing.T) {
	t.Parallel()

	core, logs := observer.New(zapcore.WarnLevel)
	pub := &fakePub{err: errors.New("amqp down")}
	svc := deliver.NewService(&fakeJobs{}, &fakeHTTP{}, pub, zap.New(core), deliver.Config{})

	svc.PublishIntent(t.Context(), &dispatch.Intent{})
	if len(pub.intents) != 0 {
		t.Fatalf("empty intent published: %+v", pub.intents)
	}

	intent := dispatch.Intent{ID: testJobID, Queue: domain.QueueDLQ, Kind: dispatch.IntentDLQ, Generation: 2}
	svc.PublishIntent(t.Context(), &intent)
	if len(pub.intents) != 1 || logs.Len() != 1 {
		t.Fatalf("intents=%+v logs=%d", pub.intents, logs.Len())
	}
}

func TestServiceWave1Contracts(t *testing.T) {
	t.Parallel()

	t.Run("delivery cap publishes CapIntent", func(t *testing.T) {
		t.Parallel()

		capIntent := dispatch.Intent{
			ID:         testJobID,
			Queue:      domain.QueueDLQ,
			Kind:       dispatch.IntentDLQ,
			Reason:     "attempts_exhausted",
			Generation: 3,
		}
		jobs := &fakeJobs{
			claimOut: deliver.ClaimOut{CapIntent: &capIntent, Cycle: 1, Attempt: 2},
			claimErr: domain.ErrDeliveryCap,
		}
		pub := &fakePub{}
		client := &fakeHTTP{}
		svc := deliver.NewService(jobs, client, pub, nil, deliver.Config{})

		res, err := svc.Deliver(t.Context(), testJobID)
		if err != nil {
			t.Fatalf("Deliver() err = %v", err)
		}

		if !res.Skipped || res.Outcome != "delivery_cap" || client.calls != 0 {
			t.Fatalf("res=%+v calls=%d", res, client.calls)
		}

		if len(pub.intents) != 1 || pub.intents[0] != capIntent {
			t.Fatalf("published = %+v, want [%+v]", pub.intents, capIntent)
		}
	})

	t.Run("ClaimOut.PayloadErr commits malformed outcome without HTTP POST", func(t *testing.T) {
		t.Parallel()

		out := baseClaimOut()
		out.Payload = nil
		out.PayloadErr = errors.New("bad bson payload")
		out.Generation = 4

		wantIntent := dispatch.Intent{
			ID:         testJobID,
			Queue:      domain.QueueDLQ,
			Kind:       dispatch.IntentDLQ,
			Reason:     "non_retryable_local",
			Generation: 5,
		}
		jobs := &fakeJobs{claimOut: out, commitIntent: wantIntent}
		client := &fakeHTTP{}
		pub := &fakePub{}
		svc := deliver.NewService(jobs, client, pub, nil, deliver.Config{})

		res, err := svc.Deliver(t.Context(), testJobID)
		if err != nil {
			t.Fatalf("Deliver() err = %v", err)
		}

		if client.calls != 0 || res.Outcome != string(domain.ClassNonRetryableLocal) {
			t.Fatalf("calls=%d res=%+v", client.calls, res)
		}

		if len(jobs.commits) != 1 || jobs.commits[0].Status != domain.StatusDead || jobs.commits[0].Generation != 4 {
			t.Fatalf("commits = %+v", jobs.commits)
		}

		if len(pub.intents) != 1 || pub.intents[0] != wantIntent {
			t.Fatalf("published = %+v, want [%+v]", pub.intents, wantIntent)
		}
	})

	t.Run("CommitOutcome intent published and generation propagated", func(t *testing.T) {
		t.Parallel()

		out := baseClaimOut()
		out.Generation = 7
		wantIntent := dispatch.Intent{
			ID:         testJobID,
			Queue:      "jobs.delay.1s",
			Kind:       dispatch.IntentRetry,
			Generation: 8,
		}
		jobs := &fakeJobs{claimOut: out, commitIntent: wantIntent}
		client := &fakeHTTP{res: deliver.HTTPResult{StatusCode: http.StatusServiceUnavailable}}
		pub := &fakePub{}
		svc := deliver.NewService(jobs, client, pub, nil, deliver.Config{})

		res, err := svc.Deliver(t.Context(), testJobID)
		if err != nil {
			t.Fatalf("Deliver() err = %v", err)
		}

		if res.Outcome != string(domain.ClassRetryable) {
			t.Fatalf("outcome = %q", res.Outcome)
		}

		if len(jobs.commits) != 1 || jobs.commits[0].Generation != 7 {
			t.Fatalf("commits = %+v", jobs.commits)
		}

		if len(pub.intents) != 1 || pub.intents[0] != wantIntent {
			t.Fatalf("published = %+v, want [%+v]", pub.intents, wantIntent)
		}
	})

	t.Run("ConfirmTimeout bounds publish independently of OutcomeTimeout", func(t *testing.T) {
		t.Parallel()

		out := baseClaimOut()
		wantIntent := dispatch.Intent{
			ID:         testJobID,
			Queue:      "jobs.delay.1s",
			Kind:       dispatch.IntentRetry,
			Generation: 2,
		}
		var pubDeadline bool
		jobs := &fakeJobs{claimOut: out, commitIntent: wantIntent}
		pub := &deadlinePub{seen: &pubDeadline}
		svc := deliver.NewService(
			jobs,
			&fakeHTTP{res: deliver.HTTPResult{StatusCode: http.StatusServiceUnavailable}},
			pub,
			nil,
			deliver.Config{
				OutcomeTimeout: time.Second,
				ConfirmTimeout: 2 * time.Second,
			},
		)

		res, err := svc.Deliver(t.Context(), testJobID)
		if err != nil {
			t.Fatalf("Deliver() err = %v", err)
		}

		if res.Outcome != string(domain.ClassRetryable) || !pubDeadline {
			t.Fatalf("res=%+v pubDeadline=%v", res, pubDeadline)
		}
	})
}

func (p *deadlinePub) Publish(ctx context.Context, _ dispatch.Intent) error {
	_, ok := ctx.Deadline()
	*p.seen = ok

	return nil
}
