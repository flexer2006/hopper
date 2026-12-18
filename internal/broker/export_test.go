package broker

import (
	"context"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type SessionConnForTest = sessionConn

type SessionChannelForTest = sessionChannel

func NewPublisher(
	publish func(ctx context.Context, exchange, key string, msg amqp.Publishing) (ConfirmWaiter, error),
	timeout time.Duration,
) *Publisher {
	if publish == nil {
		return newPublisher(nil, timeout)
	}

	return newPublisher(func(
		ctx context.Context,
		exchange, key string,
		msg amqp.Publishing,
	) (ConfirmWaiter, <-chan amqp.Return, error) {
		waiter, err := publish(ctx, exchange, key, msg)

		return waiter, nil, err
	}, timeout)
}

func NewReturningPublisher(
	publish func(ctx context.Context, exchange, key string, msg amqp.Publishing) (ConfirmWaiter, error),
	returns <-chan amqp.Return,
	timeout time.Duration,
) *Publisher {
	return newPublisher(func(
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

func NewSessionWithDial(
	cfg SessionConfig,
	dial func(uri string) (SessionConnForTest, error),
) *Session {
	sess := NewSession(cfg)
	sess.dial = dial

	return sess
}

func ScrubError(err error) error {
	return scrubURLError(err)
}
