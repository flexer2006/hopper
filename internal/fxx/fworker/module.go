package fworker

import (
	"time"

	"go.uber.org/fx"
	"go.uber.org/fx/fxevent"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/flexer2006/hopper/internal/fxx"
	"github.com/flexer2006/hopper/internal/fxx/fboot"
	"github.com/flexer2006/hopper/internal/platform"
)

const workerStopHeadroom = 4 * time.Second

func Module() fx.Option {
	return fx.Module("worker",
		fx.Provide(platform.NewLogger),
		fx.Provide(newHTTP),
		fx.Provide(newRelayHolder),
		fx.Invoke(fxx.BindRuntime),
		fx.Invoke(startHeldRelay),
		fx.Invoke(startWorker),
		fx.WithLogger(func(log *zap.Logger) fxevent.Logger {
			zl := new(fxevent.ZapLogger{Logger: log})
			zl.UseLogLevel(zapcore.DebugLevel)

			return zl
		}),
	)
}

func NewApp(opts ...fx.Option) *fx.App {
	return fboot.NewApp(
		platform.DefaultWorkerShutdownTimeout+workerStopHeadroom,
		workerStopTimeout,
		Module(),
		opts...,
	)
}

func Run() error {
	return platform.RunProcess("worker", fboot.NewProcess(NewApp(Production())))
}

func workerStopTimeout(cfg *platform.Config) time.Duration {
	return platform.WorkerStopTimeout(cfg) + workerStopHeadroom
}
