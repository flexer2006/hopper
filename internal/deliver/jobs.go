package deliver

import (
	"context"

	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
)

type ClaimIn struct{ ID, WorkerID string }

type ClaimOut struct {
	PayloadErr  error
	CapIntent   *dispatch.Intent
	Target      string
	FenceToken  string
	ID          string
	Status      domain.Status
	Payload     []byte
	Attempts    []domain.Attempt
	Cycle       int
	Attempt     int
	MaxAttempts int
	Generation  int
}

type OutcomeIn struct {
	ID           string
	FenceToken   string
	Queue        string
	Status       domain.Status
	Attempts     []domain.Attempt
	DelaySeconds int
	AttemptsDone int
	Cycle        int
	Generation   int
}

type Jobs interface {
	Claim(ctx context.Context, in ClaimIn) (ClaimOut, error)
	CommitOutcome(ctx context.Context, in OutcomeIn) (dispatch.Intent, error)
}
