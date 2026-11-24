package fxx

import (
	"context"
	"errors"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/persist"
	"github.com/flexer2006/hopper/internal/platform"
)

type BrokerOptions struct {
	ConsumerTag string
	Consume     bool
}

func MongoOptions(cfg *platform.Config) persist.Options {
	lease := cfg.ClaimLease
	if lease <= 0 {
		lease = platform.DefaultClaimLease
	}

	return persist.Options{
		URI:        cfg.MongoURI,
		Database:   cfg.MongoDatabase,
		Collection: cfg.MongoJobsCollection,
		Lease:      lease,
	}
}

func OpenStore(lc fx.Lifecycle, cfg *platform.Config) *persist.Store {
	store := new(persist.Store)
	hooks := store.BindOpenClose(MongoOptions(cfg), persist.DefaultCloseTimeout)
	lc.Append(fx.Hook{OnStart: hooks.Start, OnStop: hooks.Stop})

	return store
}

func OpenBrokerSession(
	lc fx.Lifecycle,
	cfg *platform.Config,
	log *zap.Logger,
	opts BrokerOptions,
) *broker.Session {
	sessCfg := broker.SessionConfig{
		URI:            cfg.AMQPURI,
		ConfirmTimeout: cfg.PublishConfirmTimeout,
		Log:            log,
	}

	if opts.Consume {
		sessCfg.Consume = true
		sessCfg.ConsumerQueue = cfg.QueueJobs
		sessCfg.ConsumerTag = opts.ConsumerTag
		sessCfg.Prefetch = cfg.Prefetch
	}

	sess := broker.NewSession(sessCfg)

	lc.Append(fx.Hook{
		OnStart: sess.Start,
		OnStop: func(ctx context.Context) error {
			return FilterAMQPClosed(sess.Stop(ctx))
		},
	})

	return sess
}

func CheckMongo(ctx context.Context, store *persist.Store) error {
	if store == nil {
		return persist.ErrNotOpen
	}

	return store.Ping(ctx)
}

func CheckAMQP(sess *broker.Session) error {
	if sess == nil || !sess.Healthy() {
		return broker.ErrUnavailable
	}

	return nil
}

func FilterAMQPClosed(err error) error {
	if errors.Is(err, amqp.ErrClosed) &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded) {
		return nil
	}

	return err
}

func WaitDone(ctx context.Context, wg *sync.WaitGroup) error {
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
