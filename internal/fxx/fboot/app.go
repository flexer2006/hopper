package fboot

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.uber.org/fx"

	"github.com/flexer2006/hopper/internal/platform"
)

type process struct {
	*fx.App

	wait chan platform.ShutdownSignal

	stop chan struct{}
	once sync.Once

	stopOnce sync.Once
}

const baseOptionCount = 3

func NewApp(
	fallback time.Duration,
	pick func(*platform.Config) time.Duration,
	module fx.Option,
	opts ...fx.Option,
) *fx.App {
	cfg, loadErr := platform.Load()
	timeout := fallback

	if loadErr == nil {
		cfg.FillRuntimeDefaults()
		timeout = pick(new(cfg))
	}

	base := make([]fx.Option, 0, baseOptionCount+len(opts))

	base = append(base,
		fx.StopTimeout(timeout),
		fx.Provide(func() (*platform.Config, error) {
			if loadErr != nil {
				return nil, loadErr
			}

			return new(cfg), nil
		}),
		module,
	)

	base = append(base, opts...)

	return fx.New(base...)
}

func NewProcess(app *fx.App) platform.Process {
	return &process{
		App:      app,
		once:     sync.Once{},
		wait:     nil,
		stopOnce: sync.Once{},
		stop:     make(chan struct{}),
	}
}

func (p *process) Stop(ctx context.Context) error {
	if p == nil || p.App == nil {
		return nil
	}

	err := p.App.Stop(ctx)

	p.stopOnce.Do(func() {
		if p.stop != nil {
			close(p.stop)
		}
	})

	if err != nil {
		return fmt.Errorf("fx stop: %w", err)
	}

	return nil
}

func (p *process) Wait() <-chan platform.ShutdownSignal {
	if p == nil || p.App == nil {
		ch := make(chan platform.ShutdownSignal)
		close(ch)

		return ch
	}

	p.once.Do(func() {
		p.wait = make(chan platform.ShutdownSignal, 1)
		fxWait := p.App.Wait()

		go func() {
			defer close(p.wait)

			select {
			case sig, ok := <-fxWait:
				if !ok {
					return
				}

				p.wait <- platform.ShutdownSignal{
					Signal:   sig.Signal,
					ExitCode: sig.ExitCode,
				}

			case <-p.stop:
			}
		}()
	})

	return p.wait
}
