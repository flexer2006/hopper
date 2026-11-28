package dispatch

import (
	"context"
	"errors"
	"time"
)

type Intent struct {
	NotBefore  *time.Time
	ID         string
	Queue      string
	Kind       string
	Reason     string
	Generation int
	Cycle      int
}

type Jobs interface {
	MarkPublished(ctx context.Context, id string, generation int) error
	RecoverExpiredLease(ctx context.Context, id string) (bool, error)
	ListExpiredLeases(ctx context.Context, limit int) ([]string, error)
	ListPending(ctx context.Context, limit int) ([]Intent, error)
	ListDueHealing(ctx context.Context, age time.Duration, limit int) ([]Intent, error)
	PromoteDueRetry(ctx context.Context, id string, generation int) (Intent, error)
	StartHealing(ctx context.Context, id string, generation int, age time.Duration) (Intent, error)
}

type Publisher interface {
	PublishJob(ctx context.Context, queue, jobID string) error
	PublishKnownDLQ(ctx context.Context, jobID string, cycle int, reason string) error
}

const (
	IntentEnqueue   = "enqueue"
	IntentRetry     = "retry"
	IntentDLQ       = "dlq"
	StatusPending   = "pending"
	StatusPublished = "published"
)

var (
	ErrStaleGeneration = errors.New("stale dispatch generation")
	ErrNotFound        = errors.New("dispatch intent not found")
	ErrRetryNotDue     = errors.New("retry intent not yet due")
)
