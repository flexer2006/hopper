package broker_test

import (
	"errors"
	"slices"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/domain"
)

type bindCall struct {
	name, key, exchange string
	noWait              bool
}

type fakeTopo struct {
	t           *testing.T
	qosErr      error
	confirmErr  error
	exchangeErr error
	bindErr     error
	queueErr    error
	queues      map[string]amqp.Table
	exchanges   []string
	binds       []bindCall
	qosCount    int
	qosSize     int
	qosGlobal   bool
	confirmed   bool
	confirmWait bool
}

func newFakeTopo(t *testing.T) *fakeTopo {
	t.Helper()

	return new(fakeTopo{
		t:      t,
		queues: make(map[string]amqp.Table),
	})
}

func (fake *fakeTopo) Confirm(noWait bool) error {
	fake.confirmed = true
	fake.confirmWait = !noWait

	return fake.confirmErr
}

func (fake *fakeTopo) ExchangeDeclare(
	name, kind string,
	durable, autoDelete, internal, noWait bool,
	_ amqp.Table,
) error {
	if fake.t != nil && (kind != "direct" || !durable || autoDelete || internal || noWait) {
		fake.t.Errorf("exchange %s unexpected flags: kind=%s durable=%v autoDelete=%v internal=%v noWait=%v",
			name, kind, durable, autoDelete, internal, noWait)
	}

	fake.exchanges = append(fake.exchanges, name)

	return fake.exchangeErr
}

func (fake *fakeTopo) QueueDeclare(
	name string,
	durable, autoDelete, exclusive, noWait bool,
	args amqp.Table,
) (amqp.Queue, error) {
	if fake.t != nil && (!durable || autoDelete || exclusive || noWait) {
		fake.t.Errorf("queue %s not classic durable: durable=%v autoDelete=%v exclusive=%v noWait=%v",
			name, durable, autoDelete, exclusive, noWait)
	}

	if fake.queues == nil {
		fake.queues = make(map[string]amqp.Table)
	}

	fake.queues[name] = args

	return amqp.Queue{Name: name}, fake.queueErr
}

func (fake *fakeTopo) QueueBind(name, key, exchange string, noWait bool, _ amqp.Table) error {
	fake.binds = append(fake.binds, bindCall{
		name:     name,
		key:      key,
		exchange: exchange,
		noWait:   noWait,
	})

	return fake.bindErr
}

func (fake *fakeTopo) Qos(prefetchCount, prefetchSize int, global bool) error {
	fake.qosCount = prefetchCount
	fake.qosSize = prefetchSize
	fake.qosGlobal = global

	return fake.qosErr
}

func TestDeclareExchangesAndQueues(t *testing.T) {
	t.Parallel()

	fake := newFakeTopo(t)
	if err := broker.Declare(fake); err != nil {
		t.Fatalf("Declare: %v", err)
	}

	names := allQueueNames()
	if len(fake.exchanges) != 1+len(names) {
		t.Fatalf("exchanges = %d, want %d", len(fake.exchanges), 1+len(names))
	}

	if !slices.Contains(fake.exchanges, broker.ExchangeDelayDLX) {
		t.Fatalf("missing exchange %s", broker.ExchangeDelayDLX)
	}

	for _, name := range names {
		if !slices.Contains(fake.exchanges, name) {
			t.Fatalf("missing work exchange %s", name)
		}
	}

	if len(fake.queues) != len(names) {
		t.Fatalf("queues = %d, want %d", len(fake.queues), len(names))
	}

	for _, name := range [...]string{broker.QueueJobs, domain.QueueDLQ} {
		args, ok := fake.queues[name]
		if !ok || args != nil {
			t.Fatalf("%s queue ok=%v args=%v", name, ok, args)
		}
	}
}

func TestDeclareDelayArgsAndBinds(t *testing.T) {
	t.Parallel()

	fake := newFakeTopo(t)
	if err := broker.Declare(fake); err != nil {
		t.Fatalf("Declare: %v", err)
	}

	wantTTL := map[string]int32{
		"jobs.delay.1s":  1000,
		"jobs.delay.2s":  2000,
		"jobs.delay.4s":  4000,
		"jobs.delay.8s":  8000,
		"jobs.delay.16s": 16000,
		"jobs.delay.32s": 32000,
		"jobs.delay.60s": 60000,
	}

	delays := domain.DelayQueues()
	if len(delays) != len(wantTTL) {
		t.Fatalf("delay queues = %v", delays)
	}

	for _, name := range delays {
		args, ok := fake.queues[name]
		if !ok {
			t.Fatalf("missing delay queue %s", name)
		}

		if ttl, ttlOK := args[amqp.QueueMessageTTLArg].(int32); !ttlOK || ttl != wantTTL[name] {
			t.Fatalf("%s x-message-ttl = %v (%T), want %d",
				name, args[amqp.QueueMessageTTLArg], args[amqp.QueueMessageTTLArg], wantTTL[name])
		}

		if got := args["x-dead-letter-exchange"]; got != broker.ExchangeDelayDLX {
			t.Fatalf("%s dlx = %v, want %s", name, got, broker.ExchangeDelayDLX)
		}

		if got := args["x-dead-letter-routing-key"]; got != broker.RoutingKeyJobs {
			t.Fatalf("%s dlrk = %v, want %s", name, got, broker.RoutingKeyJobs)
		}

		if _, hasExp := args["x-expires"]; hasExp {
			t.Fatalf("%s must not set x-expires", name)
		}
	}

	names := allQueueNames()
	if len(fake.binds) != 1+len(names) {
		t.Fatalf("binds = %d, want %d: %+v", len(fake.binds), 1+len(names), fake.binds)
	}

	dlxBind := bindCall{name: broker.QueueJobs, key: broker.RoutingKeyJobs, exchange: broker.ExchangeDelayDLX}
	if !slices.Contains(fake.binds, dlxBind) {
		t.Fatalf("missing delay-dlx bind %+v in %+v", dlxBind, fake.binds)
	}

	for _, name := range names {
		selfBind := bindCall{name: name, key: name, exchange: name}
		if !slices.Contains(fake.binds, selfBind) {
			t.Fatalf("missing self-bind %+v in %+v", selfBind, fake.binds)
		}
	}
}

func TestSetPrefetch(t *testing.T) {
	t.Parallel()

	t.Run("applies configured count", func(t *testing.T) {
		t.Parallel()

		fake := new(fakeTopo)
		if err := broker.SetPrefetch(fake, 4); err != nil {
			t.Fatalf("SetPrefetch(4): %v", err)
		}

		if fake.qosCount != 4 || fake.qosSize != 0 || fake.qosGlobal {
			t.Fatalf("qos = count=%d size=%d global=%v, want 4/0/false", fake.qosCount, fake.qosSize, fake.qosGlobal)
		}
	})

	t.Run("rejects zero and negative", func(t *testing.T) {
		t.Parallel()

		for _, count := range [...]int{0, -1} {
			fake := new(fakeTopo)
			if err := broker.SetPrefetch(fake, count); !errors.Is(err, broker.ErrInvalidPrefetch) {
				t.Fatalf("SetPrefetch(%d) = %v, want ErrInvalidPrefetch", count, err)
			}

			if fake.qosCount != 0 {
				t.Fatalf("SetPrefetch(%d) reached Qos", count)
			}
		}
	})

	t.Run("propagates qos error", func(t *testing.T) {
		t.Parallel()

		want := errors.New("qos")
		fake := new(fakeTopo{qosErr: want})
		if err := broker.SetPrefetch(fake, 2); !errors.Is(err, want) {
			t.Fatalf("err = %v, want %v", err, want)
		}
	})
}

func TestPreparePublisherConfirmDeclareNoQos(t *testing.T) {
	t.Parallel()

	fake := newFakeTopo(t)
	if err := broker.PreparePublisher(fake); err != nil {
		t.Fatalf("PreparePublisher: %v", err)
	}

	if !fake.confirmed || !fake.confirmWait {
		t.Fatalf("confirm.select noWait=false required, got confirmed=%v wait=%v", fake.confirmed, fake.confirmWait)
	}

	if len(fake.queues) == 0 || !slices.Contains(fake.exchanges, broker.ExchangeDelayDLX) {
		t.Fatalf("expected PreparePublisher to invoke Declare, got queues=%d exchanges=%v",
			len(fake.queues), fake.exchanges)
	}

	if fake.qosCount != 0 {
		t.Fatalf("publisher-only prepare must not set Qos, got %d", fake.qosCount)
	}
}

func TestDeclareAndPublisherErrorPaths(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		make      func(err error) *fakeTopo
		run       func(*fakeTopo) error
		name      string
		checkExch bool
	}{
		{
			name:      "publisher confirm",
			make:      func(err error) *fakeTopo { return new(fakeTopo{confirmErr: err}) },
			run:       func(f *fakeTopo) error { return broker.PreparePublisher(f) },
			checkExch: true,
		},
		{
			name: "publisher exchange",
			make: func(err error) *fakeTopo { return new(fakeTopo{exchangeErr: err}) },
			run:  func(f *fakeTopo) error { return broker.PreparePublisher(f) },
		},
		{
			name: "declare queue",
			make: func(err error) *fakeTopo { return new(fakeTopo{queueErr: err}) },
			run:  func(f *fakeTopo) error { return broker.Declare(f) },
		},
		{
			name: "declare bind",
			make: func(err error) *fakeTopo { return new(fakeTopo{bindErr: err}) },
			run:  func(f *fakeTopo) error { return broker.Declare(f) },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			want := errors.New(tc.name)
			fake := tc.make(want)

			if err := tc.run(fake); !errors.Is(err, want) {
				t.Fatalf("err = %v, want %v", err, want)
			}

			if tc.checkExch && len(fake.exchanges) != 0 {
				t.Fatal("declare must not run when confirm.select fails")
			}
		})
	}
}

func allQueueNames() []string {
	delays := domain.DelayQueues()

	return slices.Concat([]string{broker.QueueJobs, domain.QueueDLQ}, delays[:])
}
