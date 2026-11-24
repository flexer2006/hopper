package fapi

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

const apiStopHeadroom = 4 * time.Second

func Module() fx.Option {
	return fx.Module("api",
		fx.Provide(platform.NewLogger),
		fx.Provide(newRelayHolder),
		fx.Provide(newEnqueue),
		fx.Provide(newQuery),
		fx.Provide(newReplay),
		fx.Invoke(fxx.BindRuntime),
		fx.Invoke(startHeldRelay),
		fx.Invoke(startHTTP),
		fx.WithLogger(func(log *zap.Logger) fxevent.Logger {
			zl := new(fxevent.ZapLogger{Logger: log})
			zl.UseLogLevel(zapcore.DebugLevel)

			return zl
		}),
	)
}

func NewApp(opts ...fx.Option) *fx.App {
	return fboot.NewApp(
		platform.DefaultAPIShutdownTimeout+apiStopHeadroom,
		apiStopTimeout,
		Module(),
		opts...,
	)
}

func Run() error {
	return platform.RunProcess("api", fboot.NewProcess(NewApp(Production())))
}

func apiStopTimeout(cfg *platform.Config) time.Duration {
	return platform.APIStopTimeout(cfg) + apiStopHeadroom
}
