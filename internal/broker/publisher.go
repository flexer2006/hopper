package broker

import (
	"context"
	"errors"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/flexer2006/hopper/internal/domain"
)

type ConfirmWaiter interface {
	WaitContext(ctx context.Context) (bool, error)
}

type confirmChannel interface {
	PublishWithDeferredConfirmWithContext(
		ctx context.Context,
		exchange, key string,
		mandatory, immediate bool,
		msg amqp.Publishing,
	) (*amqp.DeferredConfirmation, error)
}

type publishFunc func(
	ctx context.Context,
	exchange, key string,
	msg amqp.Publishing,
) (ConfirmWaiter, <-chan amqp.Return, error)

type confirmResult struct {
	err   error
	acked bool
}

type Publisher struct {
	publish publishFunc
	sem     chan struct{}
	timeout time.Duration
}

func PublishConfirmed(
	ctx context.Context,
	channel confirmChannel,
	exchange, key string,
	msg amqp.Publishing,
) (ConfirmWaiter, error) {
	deferred, err := channel.PublishWithDeferredConfirmWithContext(
		ctx,
		exchange,
		key,
		publishMandatory,
		publishImmediate,
		msg,
	)
	if err != nil {
		return nil, fmt.Errorf("publish confirm: %w", err)
	}

	if deferred == nil {
		return nil, ErrNoConfirm
	}

	return deferred, nil
}

func (pub *Publisher) Publish(ctx context.Context, queue string, body []byte) error {
	if pub == nil || pub.publish == nil || pub.sem == nil {
		return ErrNoConfirm
	}

	waitCtx, cancel := context.WithTimeout(ctx, pub.timeout)
	defer cancel()

	select {
	case pub.sem <- struct{}{}:
		defer func() { <-pub.sem }()

	case <-waitCtx.Done():
		return fmt.Errorf("%w: %w", ErrConfirmTimeout, waitCtx.Err())
	}

	msg := amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		ContentType:  contentTypeJSON,
		Body:         body,
	}

	waiter, retCh, err := pub.publish(waitCtx, queue, queue, msg)
	if err != nil {
		return err
	}

	if waiter == nil {
		return ErrNoConfirm
	}

	return waitConfirmAndReturn(waitCtx, cancel, waiter, retCh)
}

func (pub *Publisher) PublishJob(ctx context.Context, queue, jobID string) error {
	body, err := MarshalEnqueue(jobID)
	if err != nil {
		return err
	}

	return pub.Publish(ctx, queue, body)
}

func (pub *Publisher) PublishDLQ(ctx context.Context, body []byte) error {
	_, err := ParseDLQ(body)
	if err != nil {
		return err
	}

	return pub.Publish(ctx, domain.QueueDLQ, body)
}

func (pub *Publisher) PublishKnownDLQ(ctx context.Context, jobID string, cycle int, reason string) error {
	body, err := MarshalKnownDLQ(jobID, cycle, reason)
	if err != nil {
		return err
	}

	return pub.Publish(ctx, domain.QueueDLQ, body)
}

func (pub *Publisher) PublishGhostDLQ(ctx context.Context, jobID string) error {
	body, err := MarshalGhostDLQ(jobID)
	if err != nil {
		return err
	}

	return pub.Publish(ctx, domain.QueueDLQ, body)
}

func (pub *Publisher) PublishMalformedDLQ(ctx context.Context, raw []byte) error {
	body, err := MarshalMalformedDLQ(raw)
	if err != nil {
		return err
	}

	return pub.Publish(ctx, domain.QueueDLQ, body)
}

func newReturningPublisher(publish publishFunc, timeout time.Duration) *Publisher {
	if timeout <= 0 {
		timeout = DefaultConfirmTimeout
	}

	return new(Publisher{
		publish: publish,
		timeout: timeout,
		sem:     make(chan struct{}, 1),
	})
}

func waitConfirmAndReturn(
	waitCtx context.Context,
	cancel context.CancelFunc,
	waiter ConfirmWaiter,
	retCh <-chan amqp.Return,
) error {
	if retCh == nil {
		acked, waitErr := waiter.WaitContext(waitCtx)

		return interpretConfirm(acked, waitErr)
	}

	confirmCh := make(chan confirmResult, 1)

	go func() {
		acked, waitErr := waiter.WaitContext(waitCtx)
		confirmCh <- confirmResult{err: waitErr, acked: acked}
	}()

	select {
	case ret, ok := <-retCh:
		if ok {
			cancel()
			<-confirmCh

			return unroutableError(&ret)
		}

		res := <-confirmCh

		return interpretConfirm(res.acked, res.err)

	case res := <-confirmCh:
		if ret, ok := drainReturns(retCh); ok {
			return unroutableError(&ret)
		}

		return interpretConfirm(res.acked, res.err)
	}
}

func drainReturns(retCh <-chan amqp.Return) (amqp.Return, bool) {
	if retCh == nil {
		return amqp.Return{}, false
	}

	var (
		last amqp.Return
		seen bool
	)

	for {
		select {
		case ret, ok := <-retCh:
			if !ok {
				return last, seen
			}

			last = ret
			seen = true

		default:
			return last, seen
		}
	}
}

func unroutableError(ret *amqp.Return) error {
	return fmt.Errorf(
		"%w: reply=%d %s (%s/%s)",
		ErrUnroutable,
		ret.ReplyCode,
		ret.ReplyText,
		ret.Exchange,
		ret.RoutingKey,
	)
}

func interpretConfirm(acked bool, waitErr error) error {
	if waitErr != nil {
		if errors.Is(waitErr, context.DeadlineExceeded) || errors.Is(waitErr, context.Canceled) {
			return fmt.Errorf("%w: %w", ErrConfirmTimeout, waitErr)
		}

		return fmt.Errorf("confirm wait: %w", waitErr)
	}

	if !acked {
		return ErrNack
	}

	return nil
}
