package broker

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/flexer2006/hopper/internal/domain"
)

type topologyChannel interface {
	Confirm(noWait bool) error
	ExchangeDeclare(name, kind string, durable, autoDelete, internal, noWait bool, args amqp.Table) error
	QueueDeclare(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error)
	QueueBind(name, key, exchange string, noWait bool, args amqp.Table) error
}

type qosChannel interface {
	Qos(prefetchCount, prefetchSize int, global bool) error
}

func SetPrefetchCount(channel qosChannel, count int) error {
	if count < 1 {
		return fmt.Errorf("invalid prefetch: %w", ErrInvalidPrefetch)
	}

	err := channel.Qos(count, prefetchSizeBytes, false)
	if err != nil {
		return fmt.Errorf("qos: %w", err)
	}

	return nil
}

func Declare(channel topologyChannel) error {
	err := channel.ExchangeDeclare(ExchangeDelayDLX, exchangeKindDirect, true, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("exchange declare %s: %w", ExchangeDelayDLX, err)
	}

	err = declareBoundQueue(channel, QueueJobs, nil)
	if err != nil {
		return err
	}

	err = declareBoundQueue(channel, domain.QueueDLQ, nil)
	if err != nil {
		return err
	}

	err = channel.QueueBind(QueueJobs, RoutingKeyJobs, ExchangeDelayDLX, false, nil)
	if err != nil {
		return fmt.Errorf("queue bind %s: %w", QueueJobs, err)
	}

	buckets := domain.DelayBuckets()
	for idx, name := range domain.DelayQueues() {
		err = declareBoundQueue(channel, name, DelayQueueArgs(buckets[idx]))
		if err != nil {
			return err
		}
	}

	return nil
}

func PreparePublisher(pub topologyChannel) error {
	err := pub.Confirm(false)
	if err != nil {
		return fmt.Errorf("confirm select: %w", err)
	}

	return Declare(pub)
}

func declareBoundQueue(channel topologyChannel, name string, args amqp.Table) error {
	err := channel.ExchangeDeclare(name, exchangeKindDirect, true, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("exchange declare %s: %w", name, err)
	}

	_, err = channel.QueueDeclare(name, true, false, false, false, args)
	if err != nil {
		return fmt.Errorf("queue declare %s: %w", name, err)
	}

	err = channel.QueueBind(name, name, name, false, nil)
	if err != nil {
		return fmt.Errorf("queue bind %s: %w", name, err)
	}

	return nil
}
