package dispatch

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/platform"
)

type Config struct {
	Interval, Healing, Lease time.Duration
	Limit                    int
}

type Relay struct {
	jobs                     Jobs
	pub                      Publisher
	log                      *zap.Logger
	interval, healing, lease time.Duration
	limit                    int
}

type StartStop struct{ Start, Stop func(context.Context) error }

const (
	DefaultInterval          = 2 * time.Second
	DefaultHealing           = 30 * time.Second
	DefaultLeaseScanInterval = 5 * time.Second
	DefaultLimit             = 64
	maxLimit                 = 256
)

func NewRelay(jobs Jobs, pub Publisher, cfg Config, log *zap.Logger) *Relay {
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultInterval
	}

	if cfg.Healing <= 0 {
		cfg.Healing = DefaultHealing
	}

	if cfg.Lease <= 0 {
		cfg.Lease = DefaultLeaseScanInterval
	}

	if log == nil {
		log = zap.NewNop()
	}

	rel := new(Relay{
		jobs:     jobs,
		pub:      pub,
		log:      log,
		interval: cfg.Interval,
		healing:  cfg.Healing,
		lease:    cfg.Lease,
		limit:    clampLimit(cfg.Limit),
	})

	return rel
}

func ConfigFrom(cfg *platform.Config) Config {
	if cfg == nil {
		return Config{}
	}

	return Config{
		Interval: cfg.RelayInterval,
		Healing:  cfg.HealingInterval,
		Lease:    cfg.LeaseScanInterval,
		Limit:    0,
	}
}

func NewRelayFrom(jobs Jobs, pub Publisher, cfg *platform.Config, log *zap.Logger) *Relay {
	if jobs == nil || pub == nil || cfg == nil {
		return nil
	}

	return NewRelay(jobs, pub, ConfigFrom(cfg), log)
}

func (r *Relay) BindStart() StartStop {
	var stop func(context.Context) error

	return StartStop{
		Start: func(ctx context.Context) error {
			stop = r.Start(ctx)

			return nil
		},
		Stop: func(ctx context.Context) error {
			if stop != nil {
				stopFn := stop
				stop = nil

				return stopFn(ctx)
			}

			return nil
		},
	}
}

func clampLimit(limit int) int {
	if limit <= 0 {
		return DefaultLimit
	}

	if limit > maxLimit {
		return maxLimit
	}

	return limit
}

func (r *Relay) TickPending(ctx context.Context) error {
	return r.relayPending(ctx)
}

func (r *Relay) TickHealing(ctx context.Context) error {
	return r.healPublished(ctx)
}

func (r *Relay) Publish(ctx context.Context, in Intent) error {
	err := r.publishOne(ctx, &in)
	if err != nil {
		r.logIntent("sync publish", &in, err)
	}

	return err
}

func (r *Relay) Start(parent context.Context) func(context.Context) error {
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))

	var wg sync.WaitGroup

	wg.Go(func() {
		err := r.Run(ctx)
		if err != nil && !errors.Is(err, context.Canceled) {
			r.log.Warn("relay stop", zap.Error(err))
		}
	})

	return func(stopCtx context.Context) error {
		cancel()

		return waitDone(stopCtx, &wg)
	}
}

func (r *Relay) relayPending(ctx context.Context) error {
	items, err := r.jobs.ListPending(ctx, r.limit)
	if err != nil {
		return err
	}

	for i := range items {
		pubErr := r.publishOne(ctx, &items[i])
		if pubErr != nil {
			r.logIntent("relay publish", &items[i], pubErr)
		}
	}

	return nil
}

func (r *Relay) healPublished(ctx context.Context) error {
	items, err := r.jobs.ListDueHealing(ctx, r.healing, r.limit)
	if err != nil {
		return err
	}

	for i := range items {
		next, healErr := r.jobs.StartHealing(ctx, items[i].ID, items[i].Generation, r.healing)
		if skipIntent(healErr) {
			continue
		}

		if healErr != nil {
			r.logIntent("relay heal", &items[i], healErr)

			continue
		}

		pubErr := r.publishOne(ctx, &next)
		if pubErr != nil {
			r.logIntent("relay heal publish", &next, pubErr)
		}
	}

	return nil
}

func (r *Relay) publishOne(ctx context.Context, in *Intent) error {
	target, err := r.prepare(ctx, in)
	if skipIntent(err) {
		return nil
	}

	if err != nil {
		return err
	}

	pubErr := r.publishIntent(ctx, &target)
	if pubErr != nil {
		return pubErr
	}

	markErr := r.jobs.MarkPublished(ctx, target.ID, target.Generation)
	if skipIntent(markErr) {
		return nil
	}

	return markErr
}

func (r *Relay) publishIntent(ctx context.Context, target *Intent) error {
	if target.Kind == IntentDLQ {
		return r.pub.PublishKnownDLQ(ctx, target.ID, target.Cycle, target.Reason)
	}

	return r.pub.PublishJob(ctx, target.Queue, target.ID)
}

func (r *Relay) prepare(ctx context.Context, in *Intent) (Intent, error) {
	if in.Kind != IntentRetry {
		return *in, nil
	}

	next, err := r.jobs.PromoteDueRetry(ctx, in.ID, in.Generation)
	if errors.Is(err, ErrRetryNotDue) {
		return *in, nil
	}

	if err != nil {
		return Intent{}, err
	}

	return next, nil
}

func skipIntent(err error) bool {
	return errors.Is(err, ErrStaleGeneration) || errors.Is(err, ErrNotFound)
}

func (r *Relay) logIntent(msg string, in *Intent, err error) {
	r.log.Warn(msg,
		zap.String("job_id", in.ID),
		zap.Int("generation", in.Generation),
		zap.String("outcome", "pending"),
		zap.Error(err),
	)
}

func waitDone(ctx context.Context, wg *sync.WaitGroup) error {
	done := make(chan struct{})

	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
