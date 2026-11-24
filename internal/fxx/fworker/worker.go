package fworker

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"

	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/egress"
	"github.com/flexer2006/hopper/internal/fxx"
	"github.com/flexer2006/hopper/internal/platform"
	"github.com/flexer2006/hopper/internal/worker"
)

type consumerCanceler interface {
	CancelConsumer() error
}

type workerLife struct {
	fx.In

	Jobs       deliver.Jobs
	Client     deliver.HTTP
	LC         fx.Lifecycle
	Shutdowner fx.Shutdowner
	Source     worker.Source
	Log        *zap.Logger
	Holder     *relayHolder
	Cfg        *platform.Config
	Pub        *broker.Publisher `optional:"true"`
}

func newHTTP(cfg *platform.Config) deliver.HTTP {
	return egress.NewWithLimits(cfg.HTTPTimeout, int64(cfg.MaxResponseBytes))
}

func startWorker(in workerLife) {
	var aux worker.AuxiliaryDLQ
	if in.Pub != nil {
		aux = in.Pub
	}

	var pub deliver.OutboxPublisher
	if in.Holder != nil && in.Holder.relay != nil {
		pub = in.Holder.relay
	}

	cfg := worker.Config{
		Now:            nil,
		ParseEnqueue:   broker.ParseEnqueue,
		WorkerID:       workerID(in.Cfg.WorkerID),
		AttemptBudget:  in.Cfg.AttemptBudget(),
		OutcomeTimeout: in.Cfg.MongoOutcomeTimeout,
		ConfirmTimeout: in.Cfg.PublishConfirmTimeout,
	}

	loop := worker.New(in.Jobs, in.Client, pub, aux, in.Log, cfg)

	var (
		stopping atomic.Bool
		stopLoop func(context.Context) error
	)

	in.LC.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			stopLoop = runWorkerLoop(ctx, loop, in.Source, in.Log, in.Shutdowner, &stopping)

			return nil
		},
		OnStop: func(ctx context.Context) error {
			stopping.Store(true)

			var cancelErr error
			if canceler, ok := in.Source.(consumerCanceler); ok {
				cancelErr = canceler.CancelConsumer()
			}

			var stopErr error

			if stopLoop != nil {
				stopFn := stopLoop
				stopLoop = nil

				drainCtx, cancel := context.WithTimeout(
					context.WithoutCancel(ctx),
					in.Cfg.WorkerShutdownTimeout,
				)
				defer cancel()

				stopErr = stopFn(drainCtx)
			}

			return errors.Join(cancelErr, stopErr)
		},
	})
}

func runWorkerLoop(
	parent context.Context,
	loop *worker.Worker,
	src worker.Source,
	log *zap.Logger,
	shutdowner fx.Shutdowner,
	stopping *atomic.Bool,
) func(context.Context) error {
	runCtx, cancel := context.WithCancel(context.WithoutCancel(parent))

	var wg sync.WaitGroup

	wg.Go(func() {
		runErr := loop.Run(runCtx, src)
		if runErr != nil && runCtx.Err() == nil && !stopping.Load() {
			failFastConsume(log, shutdowner, runErr)
		}
	})

	return func(stopCtx context.Context) error {
		cancel()

		return fxx.WaitDone(stopCtx, &wg)
	}
}

func failFastConsume(log *zap.Logger, shutdowner fx.Shutdowner, runErr error) {
	log.Error("worker run", zap.Error(runErr))

	if shutdowner == nil {
		return
	}

	shutErr := shutdowner.Shutdown(fx.ExitCode(1))
	if shutErr != nil {
		log.Error("worker shutdown", zap.Error(shutErr))
	}
}

func workerID(configured string) string {
	const maxWorkerID = 128

	name := configured
	if name == "" {
		host, err := os.Hostname()
		if err != nil {
			return "worker"
		}
		if host == "" {
			return "worker"
		}

		name = host
	}

	if len(name) > maxWorkerID {
		return name[:maxWorkerID]
	}

	return name
}
