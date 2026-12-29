package dispatch_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/platform"
)

type stubJobs struct {
	promoteErr   error
	healErr      error
	markErr      error
	recoverErr   error
	listErr      error
	healList     error
	leaseErr     error
	recovered    []string
	healing      []dispatch.Intent
	expired      []string
	pending      []dispatch.Intent
	pendingCalls int
	healingCalls int
	pendingLimit int
	mu           sync.Mutex
	recoverOK    bool
	allDeadlines bool
	deadlineInit bool
}

func (s *stubJobs) MarkPublished(_ context.Context, _ string, _ int) error { return s.markErr }

func (s *stubJobs) RecoverExpiredLease(_ context.Context, id string) (bool, error) {
	s.mu.Lock()

	s.recovered = append(s.recovered, id)
	err := s.recoverErr
	ok := s.recoverOK

	s.mu.Unlock()

	if err != nil {
		return false, err
	}

	return ok, nil
}

func (s *stubJobs) ListExpiredLeases(_ context.Context, _ int) ([]string, error) {
	return s.expired, s.leaseErr
}

func (s *stubJobs) ListPending(ctx context.Context, limit int) ([]dispatch.Intent, error) {
	s.mu.Lock()
	s.pendingCalls++
	s.pendingLimit = limit
	s.recordDeadline(ctx)
	s.mu.Unlock()

	return s.pending, s.listErr
}

func (s *stubJobs) ListDueHealing(ctx context.Context, _ time.Duration, _ int) ([]dispatch.Intent, error) {
	s.mu.Lock()
	s.healingCalls++
	s.recordDeadline(ctx)
	s.mu.Unlock()

	return s.healing, s.healList
}

func (s *stubJobs) PromoteDueRetry(_ context.Context, _ string, _ int) (dispatch.Intent, error) {
	return dispatch.Intent{}, s.promoteErr
}

func (s *stubJobs) StartHealing(_ context.Context, _ string, _ int, _ time.Duration) (dispatch.Intent, error) {
	if s.healErr != nil {
		return dispatch.Intent{}, s.healErr
	}

	if len(s.healing) == 0 {
		return dispatch.Intent{}, nil
	}

	return s.healing[0], nil
}

func (s *stubJobs) snapshotRecovered() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.recovered)
}

func (s *stubJobs) lastLimit() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.pendingLimit
}

func (s *stubJobs) recordDeadline(ctx context.Context) {
	_, ok := ctx.Deadline()
	if !s.deadlineInit {
		s.deadlineInit = true
		s.allDeadlines = ok
	} else {
		s.allDeadlines = s.allDeadlines && ok
	}
}

func (s *stubJobs) pendingCallsCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.pendingCalls
}

func (s *stubJobs) healingCallsCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.healingCalls
}

func (s *stubJobs) sawDeadlines() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.deadlineInit && s.allDeadlines
}

func TestRelayTickListErrors(t *testing.T) {
	t.Parallel()

	want := errors.New("list")
	rel := dispatch.NewRelay(&stubJobs{listErr: want}, new(recPub), dispatch.Config{Limit: 8}, zap.NewNop())

	err := rel.TickPending(t.Context())
	if !errors.Is(err, want) {
		t.Fatalf("TickPending() err = %v", err)
	}

	rel = dispatch.NewRelay(&stubJobs{healList: want}, new(recPub), dispatch.Config{Limit: 8}, zap.NewNop())
	err = rel.TickHealing(t.Context())
	if !errors.Is(err, want) {
		t.Fatalf("TickHealing() heal list err = %v", err)
	}
}

func TestNewRelayFromRequiresDeps(t *testing.T) {
	t.Parallel()

	if dispatch.NewRelayFrom(nil, new(recPub), new(platform.Config), nil) != nil {
		t.Fatal("NewRelayFrom without jobs must be nil")
	}

	if dispatch.NewRelayFrom(&stubJobs{}, nil, new(platform.Config), nil) != nil {
		t.Fatal("NewRelayFrom without publisher must be nil")
	}

	if dispatch.NewRelayFrom(&stubJobs{}, new(recPub), nil, nil) != nil {
		t.Fatal("NewRelayFrom without config must be nil")
	}

	cfg := new(platform.Config)
	cfg.RelayInterval = time.Second
	cfg.HealingInterval = 2 * time.Second
	cfg.LeaseScanInterval = 3 * time.Second

	got := dispatch.ConfigFrom(cfg)
	if got.Interval != time.Second || got.Healing != 2*time.Second || got.Lease != 3*time.Second {
		t.Fatalf("ConfigFrom() = %+v", got)
	}

	rel := dispatch.NewRelayFrom(&stubJobs{}, new(recPub), cfg, nil)
	if rel == nil {
		t.Fatal("NewRelayFrom with deps must be non-nil")
	}
}

func TestRelayBindStartStop(t *testing.T) {
	t.Parallel()

	rel := dispatch.NewRelay(&stubJobs{}, new(recPub), dispatch.Config{Limit: 8}, zap.NewNop())
	hooks := rel.BindStart()

	err := hooks.Stop(t.Context())
	if err != nil {
		t.Fatalf("stop before start = %v", err)
	}

	err = hooks.Start(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	err = hooks.Stop(t.Context())
	if err != nil {
		t.Fatal(err)
	}
}

func TestRelayHealErrorPaths(t *testing.T) {
	t.Parallel()

	item := dispatch.Intent{
		ID:         testJobID,
		Queue:      "jobs",
		Kind:       dispatch.IntentEnqueue,
		Generation: 2,
	}

	rel := dispatch.NewRelay(&stubJobs{
		healing: []dispatch.Intent{item},
		healErr: dispatch.ErrNotFound,
	}, new(recPub), dispatch.Config{Limit: 8}, zap.NewNop())

	err := rel.TickHealing(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	rel = dispatch.NewRelay(&stubJobs{
		healing: []dispatch.Intent{item},
		healErr: errors.New("mongo"),
	}, new(recPub), dispatch.Config{Limit: 8}, zap.NewNop())

	err = rel.TickHealing(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	rel = dispatch.NewRelay(&stubJobs{
		healing: []dispatch.Intent{item},
	}, &recPub{err: errors.New("nack")}, dispatch.Config{Limit: 8}, zap.NewNop())

	err = rel.TickHealing(t.Context())
	if err != nil {
		t.Fatal(err)
	}
}

func TestRelayPromoteAndMarkSkip(t *testing.T) {
	t.Parallel()

	item := dispatch.Intent{
		ID:         testJobID,
		Queue:      "jobs.delay.1s",
		Kind:       dispatch.IntentRetry,
		Generation: 2,
	}

	rel := dispatch.NewRelay(&stubJobs{
		pending:    []dispatch.Intent{item},
		promoteErr: dispatch.ErrStaleGeneration,
	}, new(recPub), dispatch.Config{Limit: 4096}, zap.NewNop())

	err := rel.TickPending(t.Context())
	if err != nil {
		t.Fatal(err)
	}
}

func TestRelayNotDueRetryPublishesDelayQueue(t *testing.T) {
	t.Parallel()

	item := dispatch.Intent{
		ID:         testJobID,
		Queue:      "jobs.delay.60s",
		Kind:       dispatch.IntentRetry,
		Generation: 2,
	}

	pub := new(recPub)
	rel := dispatch.NewRelay(&stubJobs{
		pending:    []dispatch.Intent{item},
		promoteErr: dispatch.ErrRetryNotDue,
	}, pub, dispatch.Config{Limit: 8}, zap.NewNop())

	err := rel.TickPending(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if hit := pub.last(); hit.n != 1 || hit.queue != "jobs.delay.60s" {
		t.Fatalf("not-due retry publish = %+v, want jobs.delay.60s", hit)
	}
}

func TestRelayHealSkipsStaleGeneration(t *testing.T) {
	t.Parallel()

	item := dispatch.Intent{
		ID:         testJobID,
		Queue:      "jobs",
		Kind:       dispatch.IntentEnqueue,
		Generation: 2,
	}

	pub := new(recPub)
	rel := dispatch.NewRelay(&stubJobs{
		healing: []dispatch.Intent{item},
		healErr: dispatch.ErrStaleGeneration,
	}, pub, dispatch.Config{Limit: 8}, zap.NewNop())

	err := rel.TickHealing(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if pub.last().n != 0 {
		t.Fatalf("stale heal published n=%d", pub.last().n)
	}
}
