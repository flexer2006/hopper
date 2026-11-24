package broker

import (
	"math"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TTLMillis(seconds int) int32 {
	if seconds < 0 || seconds > math.MaxInt32/msPerSecond {
		return 0
	}

	return int32(seconds) * int32(msPerSecond)
}

func DelayQueueArgs(seconds int) amqp.Table {
	return amqp.Table{
		amqp.QueueMessageTTLArg: TTLMillis(seconds),
		argDLX:                  ExchangeDelayDLX,
		argDLRK:                 RoutingKeyJobs,
	}
}
