package query

import (
	"context"
	"encoding/json/jsontext"
	"time"

	"github.com/flexer2006/hopper/internal/domain"
)

type Job struct {
	UpdatedAt, CreatedAt                          time.Time
	Target                                        string
	Status                                        domain.Status
	Type                                          domain.JobType
	ID                                            string
	Attempts                                      []Attempt
	ReplayHistory                                 []ReplayEvent
	Payload                                       jsontext.Value
	Cycle, AttemptsDone, MaxAttempts, ReplayCount int
}

type Attempt struct {
	At                                    time.Time
	Error, Outcome, FailureClass          string
	Cycle, Number, DurationMS, StatusCode int
}

type ReplayEvent struct {
	At                 time.Time
	By                 string
	FromCycle, ToCycle int
}

type Store interface {
	Get(ctx context.Context, id string) (Job, error)
	ListDead(ctx context.Context, limit int) ([]Job, error)
}

type Service struct{ store Store }

const DefaultListLimit = 50

func NewService(store Store) *Service {
	svc := new(Service{
		store: store,
	})

	return svc
}

func (s *Service) Get(ctx context.Context, id string) (Job, error) { return s.store.Get(ctx, id) }

func (s *Service) ListDead(ctx context.Context) ([]Job, error) {
	return s.store.ListDead(ctx, DefaultListLimit)
}
