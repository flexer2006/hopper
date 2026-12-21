package broker_test

import (
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/flexer2006/hopper/internal/broker"
)

func TestTTLMillisMatchesSecondsTimes1000(t *testing.T) {
	t.Parallel()

	for _, tc := range [...]struct {
		seconds int
		want    int32
	}{
		{seconds: 1, want: 1000},
		{seconds: 60, want: 60000},
		{seconds: -1, want: 0},
	} {
		if got := broker.TTLMillis(tc.seconds); got != tc.want {
			t.Fatalf("TTLMillis(%d) = %d, want %d", tc.seconds, got, tc.want)
		}
	}
}

func TestDelayQueueArgs(t *testing.T) {
	t.Parallel()

	args := broker.DelayQueueArgs(4)

	if ttl, ok := args[amqp.QueueMessageTTLArg].(int32); !ok || ttl != 4000 {
		t.Fatalf(
			"x-message-ttl = %v (%T), want int32(4000)",
			args[amqp.QueueMessageTTLArg],
			args[amqp.QueueMessageTTLArg],
		)
	}

	if got := args["x-dead-letter-exchange"]; got != broker.ExchangeDelayDLX {
		t.Fatalf("dlx = %v, want %s", got, broker.ExchangeDelayDLX)
	}

	if got := args["x-dead-letter-routing-key"]; got != broker.RoutingKeyJobs {
		t.Fatalf("dlrk = %v, want %s", got, broker.RoutingKeyJobs)
	}

	if _, hasExp := args["x-expires"]; hasExp {
		t.Fatal("delay queue args must not set x-expires")
	}
}
