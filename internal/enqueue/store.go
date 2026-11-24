package enqueue

import (
	"context"

	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
)

type Record struct {
	Payload                              []byte
	ID, Target, ProducerKey, RequestHash string
	Type                                 domain.JobType
	MaxAttempts                          int
}

type Existing struct {
	ID, RequestHash, DispatchStatus, Queue, Kind string
	Status                                       domain.Status
	Generation                                   int
}

type Result struct {
	ID       string
	Accepted bool
}

type Store interface {
	Insert(ctx context.Context, rec Record) error
	ByProducerKey(ctx context.Context, key string) (Existing, error)
}

type Publisher interface {
	Publish(ctx context.Context, in dispatch.Intent) error
}
