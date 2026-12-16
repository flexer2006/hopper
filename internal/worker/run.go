package worker

import (
	"context"
	"errors"
	"fmt"

	"go.uber.org/zap"
)

type Source interface {
	Next(ctx context.Context) (Delivery, error)
}

var errProcessPanic = errors.New("worker process panic")

func (w *Worker) Run(ctx context.Context, src Source) error {
	if w == nil || src == nil {
		return ErrUnconfigured
	}

	err := w.consume(ctx, src)
	if err != nil {
		return fmt.Errorf("worker consume: %w", err)
	}

	return nil
}

func (w *Worker) consume(ctx context.Context, src Source) error {
	for {
		msg, err := src.Next(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}

			return err
		}

		procCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.budget)
		procErr := w.processSafe(procCtx, msg)

		cancel()

		if procErr != nil {
			if ctx.Err() == nil {
				w.log.Warn("process", zap.Error(procErr))
			}

			if msg != nil {
				nackErr := msg.Nack(true)
				if nackErr != nil {
					return fmt.Errorf("nack delivery: %w", nackErr)
				}
			}
		}
	}
}

func (w *Worker) processSafe(ctx context.Context, msg Delivery) error {
	var procErr error

	func() {
		defer func() {
			if rec := recover(); rec != nil {
				w.log.Error("worker panic", zap.String("panic_type", fmt.Sprintf("%T", rec)))
				procErr = errProcessPanic
			}
		}()

		procErr = w.Process(ctx, msg)
	}()

	return procErr
}
