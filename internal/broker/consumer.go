package broker

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	opAck         = "ack"
	opNack        = "nack"
	opNackRequeue = "nack requeue"
)

func Ack(delivery *amqp.Delivery) error {
	return settle(delivery, opAck, func(d *amqp.Delivery) error {
		return d.Ack(ackMultiple)
	})
}

func NackDrop(delivery *amqp.Delivery) error {
	return settle(delivery, opNack, func(d *amqp.Delivery) error {
		return d.Nack(ackMultiple, nackDrop)
	})
}

func NackRequeue(delivery *amqp.Delivery) error {
	return settle(delivery, opNackRequeue, func(d *amqp.Delivery) error {
		return d.Nack(ackMultiple, nackRequeue)
	})
}

func settle(delivery *amqp.Delivery, op string, call func(*amqp.Delivery) error) error {
	if delivery == nil || delivery.Acknowledger == nil {
		return ErrAckChannel
	}

	err := call(delivery)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	return nil
}
