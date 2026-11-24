package broker

import (
	"context"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type SessionConnForTest = sessionConn

type SessionChannelForTest = sessionChannel

func PrepareWithPrefetch(pub topologyChannel, sub qosChannel, prefetch int) error {
	if prefetch < 1 {
		return fmt.Errorf("invalid prefetch: %w", ErrInvalidPrefetch)
	}

	err := PreparePublisher(pub)
	if err != nil {
		return err
	}

	return SetPrefetchCount(sub, prefetch)
}

func NewPublisher(
	publish func(ctx context.Context, exchange, key string, msg amqp.Publishing) (ConfirmWaiter, error),
	timeout time.Duration,
) *Publisher {
	if publish == nil {
		return newReturningPublisher(nil, timeout)
	}

	return newReturningPublisher(func(
		ctx context.Context,
		exchange, key string,
		msg amqp.Publishing,
	) (ConfirmWaiter, <-chan amqp.Return, error) {
		waiter, err := publish(ctx, exchange, key, msg)

		return waiter, nil, err
	}, timeout)
}

func LazyPublisher(channel func() *amqp.Channel, timeout time.Duration) *Publisher {
	var (
		lastCh  *amqp.Channel
		lastRet <-chan amqp.Return
	)

	return newReturningPublisher(func(
		ctx context.Context,
		exchange, key string,
		msg amqp.Publishing,
	) (ConfirmWaiter, <-chan amqp.Return, error) {
		if channel == nil {
			return nil, nil, ErrUnavailable
		}

		current := channel()
		if current == nil {
			return nil, nil, ErrUnavailable
		}

		if current != lastCh {
			lastCh = current
			lastRet = current.NotifyReturn(make(chan amqp.Return, returnBufferSize))
		}

		_, _ = drainReturns(lastRet)

		waiter, err := PublishConfirmed(ctx, current, exchange, key, msg)
		if err != nil {
			return nil, nil, err
		}

		return waiter, lastRet, nil
	}, timeout)
}

func NewReturningPublisherForTest(
	publish func(ctx context.Context, exchange, key string, msg amqp.Publishing) (ConfirmWaiter, error),
	returns <-chan amqp.Return,
	timeout time.Duration,
) *Publisher {
	return newReturningPublisher(func(
		ctx context.Context,
		exchange, key string,
		msg amqp.Publishing,
	) (ConfirmWaiter, <-chan amqp.Return, error) {
		_, _ = drainReturns(returns)

		waiter, err := publish(ctx, exchange, key, msg)
		if err != nil {
			return nil, nil, err
		}

		return waiter, returns, nil
	}, timeout)
}

func NewSessionWithDialForTest(
	cfg SessionConfig,
	dial func(uri string) (SessionConnForTest, error),
) *Session {
	sess := NewSession(cfg)
	sess.dial = dial

	return sess
}

func ScrubErrorForTest(err error) error {
	return scrubURLError(err)
}
