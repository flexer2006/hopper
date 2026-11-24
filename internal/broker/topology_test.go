package broker_test

import (
	"errors"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/goleak"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/domain"
)

type exchangeCall struct {
	name, kind                            string
	args                                  amqp.Table
	durable, autoDelete, internal, noWait bool
}

type queueCall struct {
	name                                   string
	args                                   amqp.Table
	durable, autoDelete, exclusive, noWait bool
}

type bindCall struct {
	name, key, exchange string
	noWait              bool
}

type fakeTopo struct {
	exchanges                                          []exchangeCall
	queues                                             []queueCall
	binds                                              []bindCall
	confirmErr, exchangeErr, bindErr, qosErr, queueErr error
	qosCount, qosSize                                  int
	qosGlobal, confirmed, confirmWait                  bool
}

func (fake *fakeTopo) Confirm(noWait bool) error {
	fake.confirmed = true
	fake.confirmWait = !noWait

	return fake.confirmErr
}

func (fake *fakeTopo) ExchangeDeclare(
	name, kind string,
	durable, autoDelete, internal, noWait bool,
	args amqp.Table,
) error {
	fake.exchanges = append(fake.exchanges, exchangeCall{
		name:       name,
		kind:       kind,
		durable:    durable,
		autoDelete: autoDelete,
		internal:   internal,
		noWait:     noWait,
		args:       args,
	})

	return fake.exchangeErr
}

func (fake *fakeTopo) QueueDeclare(
	name string,
	durable, autoDelete, exclusive, noWait bool,
	args amqp.Table,
) (amqp.Queue, error) {
	fake.queues = append(fake.queues, queueCall{
		name:       name,
		durable:    durable,
		autoDelete: autoDelete,
		exclusive:  exclusive,
		noWait:     noWait,
		args:       args,
	})

	return amqp.Queue{Name: name}, fake.queueErr
}

func (fake *fakeTopo) QueueBind(name, key, exchange string, noWait bool, args amqp.Table) error {
	fake.binds = append(fake.binds, bindCall{
		name:     name,
		key:      key,
		exchange: exchange,
		noWait:   noWait,
	})
	_ = args

	return fake.bindErr
}

func (fake *fakeTopo) Qos(prefetchCount, prefetchSize int, global bool) error {
	fake.qosCount = prefetchCount
	fake.qosSize = prefetchSize
	fake.qosGlobal = global

	return fake.qosErr
}

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestDeclareClassicDurableTTLAndDLRK(t *testing.T) {
	t.Parallel()

	fake := &fakeTopo{}

	err := broker.Declare(fake)
	if err != nil {
		t.Fatalf("Declare: %v", err)
	}

	names := allQueueNames()

	wantExchanges := 1 + len(names)
	if len(fake.exchanges) != wantExchanges {
		t.Fatalf("exchanges = %d, want %d (delay dlx + one per queue)", len(fake.exchanges), wantExchanges)
	}

	byExch := make(map[string]exchangeCall, len(fake.exchanges))
	for _, item := range fake.exchanges {
		byExch[item.name] = item
		if item.kind != "direct" || !item.durable || item.autoDelete || item.internal {
			t.Fatalf("exchange %s = %+v", item.name, item)
		}
	}

	if byExch[broker.ExchangeDelayDLX].name == "" {
		t.Fatalf("missing %s: %+v", broker.ExchangeDelayDLX, fake.exchanges)
	}

	for _, name := range names {
		if byExch[name].name == "" {
			t.Fatalf("missing work exchange %s: %+v", name, fake.exchanges)
		}
	}

	if len(fake.queues) != len(names) {
		t.Fatalf("queues = %d, want %d", len(fake.queues), len(names))
	}

	byName := make(map[string]queueCall, len(fake.queues))
	for _, queued := range fake.queues {
		if !queued.durable || queued.autoDelete || queued.exclusive {
			t.Fatalf("queue %s not classic durable: %+v", queued.name, queued)
		}

		byName[queued.name] = queued
	}

	jobs, ok := byName[broker.QueueJobs]
	if !ok || jobs.args != nil {
		t.Fatalf("jobs queue args = %v", jobs.args)
	}

	dlq, ok := byName[domain.QueueDLQ]
	if !ok || dlq.args != nil {
		t.Fatalf("dlq queue args = %v", dlq.args)
	}

	delays := domain.DelayQueues()

	wantTTL := map[string]int32{
		"jobs.delay.1s":  1000,
		"jobs.delay.2s":  2000,
		"jobs.delay.4s":  4000,
		"jobs.delay.8s":  8000,
		"jobs.delay.16s": 16000,
		"jobs.delay.32s": 32000,
		"jobs.delay.60s": 60000,
	}

	if len(delays) != len(wantTTL) {
		t.Fatalf("delay queues = %v", delays)
	}

	for _, name := range delays {
		queued, exists := byName[name]
		if !exists {
			t.Fatalf("missing delay queue %s", name)
		}

		ttl, ttlOK := queued.args[amqp.QueueMessageTTLArg].(int32)
		if !ttlOK || ttl != wantTTL[name] {
			t.Fatalf(
				"%s x-message-ttl = %v (%T), want %d",
				name,
				queued.args[amqp.QueueMessageTTLArg],
				queued.args[amqp.QueueMessageTTLArg],
				wantTTL[name],
			)
		}

		if queued.args["x-dead-letter-exchange"] != broker.ExchangeDelayDLX {
			t.Fatalf("%s dlx = %v", name, queued.args["x-dead-letter-exchange"])
		}

		if queued.args["x-dead-letter-routing-key"] != broker.RoutingKeyJobs {
			t.Fatalf("%s dlrk = %v, want jobs (AT-INT-01 / REL-03)", name, queued.args["x-dead-letter-routing-key"])
		}

		if _, hasExp := queued.args["x-expires"]; hasExp {
			t.Fatalf("%s must not set x-expires", name)
		}
	}

	if len(fake.binds) != len(names)+1 {
		t.Fatalf("binds = %d, want %d; %+v", len(fake.binds), len(names)+1, fake.binds)
	}

	byBind := make(map[string]bindCall, len(fake.binds))
	for _, item := range fake.binds {
		byBind[item.exchange+"|"+item.name+"|"+item.key] = item
	}

	if byBind[broker.ExchangeDelayDLX+"|"+broker.QueueJobs+"|"+broker.RoutingKeyJobs].name == "" {
		t.Fatalf("missing delay-dlx bind: %+v", fake.binds)
	}

	for _, name := range names {
		if byBind[name+"|"+name+"|"+name].name == "" {
			t.Fatalf("missing self-bind for %s: %+v", name, fake.binds)
		}
	}
}

func TestTTLMillisMatchesSecondsTimes1000(t *testing.T) {
	t.Parallel()

	if got := broker.TTLMillis(1); got != 1000 {
		t.Fatalf("TTLMillis(1) = %d", got)
	}

	if got := broker.TTLMillis(60); got != 60000 {
		t.Fatalf("TTLMillis(60) = %d", got)
	}

	if got := broker.TTLMillis(-1); got != 0 {
		t.Fatalf("TTLMillis(-1) = %d", got)
	}
}

func TestPrepareConfirmDeclarePrefetch1(t *testing.T) {
	t.Parallel()

	fake := &fakeTopo{}

	err := broker.PrepareWithPrefetch(fake, fake, broker.PrefetchCount)
	if err != nil {
		t.Fatalf("PrepareWithPrefetch: %v", err)
	}

	if !fake.confirmed || !fake.confirmWait {
		t.Fatalf("confirm.select noWait=false required, got confirmed=%v wait=%v", fake.confirmed, fake.confirmWait)
	}

	if fake.qosCount != broker.PrefetchCount || fake.qosSize != 0 || fake.qosGlobal {
		t.Fatalf("qos = count=%d size=%d global=%v, want prefetch 1", fake.qosCount, fake.qosSize, fake.qosGlobal)
	}
}

func TestPrepareErrorPaths(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name string
		make func(err error) *fakeTopo
	}{
		{name: "confirm", make: func(err error) *fakeTopo { return &fakeTopo{confirmErr: err} }},
		{name: "exchange", make: func(err error) *fakeTopo { return &fakeTopo{exchangeErr: err} }},
		{name: "qos", make: func(err error) *fakeTopo { return &fakeTopo{qosErr: err} }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			want := errors.New(tc.name)
			fake := tc.make(want)

			err := broker.PrepareWithPrefetch(fake, fake, broker.PrefetchCount)
			if !errors.Is(err, want) {
				t.Fatalf("err = %v", err)
			}
		})
	}
}

func TestSetPrefetchCountAndConfiguredPrepare(t *testing.T) {
	t.Parallel()

	t.Run("applies configured count", func(t *testing.T) {
		t.Parallel()

		fake := &fakeTopo{}
		if err := broker.SetPrefetchCount(fake, 4); err != nil {
			t.Fatalf("SetPrefetchCount(4): %v", err)
		}
		if fake.qosCount != 4 || fake.qosSize != 0 || fake.qosGlobal {
			t.Fatalf("qos = count=%d size=%d global=%v, want 4/0/false", fake.qosCount, fake.qosSize, fake.qosGlobal)
		}
	})

	t.Run("rejects zero and negative", func(t *testing.T) {
		t.Parallel()

		for _, count := range [...]int{0, -1} {
			fake := &fakeTopo{}
			if err := broker.SetPrefetchCount(fake, count); err == nil {
				t.Fatalf("SetPrefetchCount(%d): expected error", count)
			}
			if fake.qosCount != 0 {
				t.Fatalf("SetPrefetchCount(%d) reached Qos", count)
			}
		}
	})

	t.Run("propagates qos error", func(t *testing.T) {
		t.Parallel()

		want := errors.New("qos")
		fake := &fakeTopo{qosErr: want}
		if err := broker.SetPrefetchCount(fake, 2); !errors.Is(err, want) {
			t.Fatalf("err = %v, want %v", err, want)
		}
	})

	t.Run("configured prepare applies count once", func(t *testing.T) {
		t.Parallel()

		fake := &fakeTopo{}
		if err := broker.PrepareWithPrefetch(fake, fake, 4); err != nil {
			t.Fatalf("PrepareWithPrefetch(4): %v", err)
		}
		if fake.qosCount != 4 || fake.qosSize != 0 || fake.qosGlobal {
			t.Fatalf("qos = count=%d size=%d global=%v, want 4/0/false", fake.qosCount, fake.qosSize, fake.qosGlobal)
		}
	})

	t.Run("configured prepare rejects invalid count", func(t *testing.T) {
		t.Parallel()

		fake := &fakeTopo{}
		if err := broker.PrepareWithPrefetch(fake, fake, 0); err == nil {
			t.Fatal("PrepareWithPrefetch(0): expected error")
		}
	})
}

func TestPreparePublisherConfirmDeclareNoQos(t *testing.T) {
	t.Parallel()

	fake := &fakeTopo{}

	err := broker.PreparePublisher(fake)
	if err != nil {
		t.Fatalf("PreparePublisher: %v", err)
	}

	if !fake.confirmed || !fake.confirmWait {
		t.Fatalf("confirm.select noWait=false required, got confirmed=%v wait=%v", fake.confirmed, fake.confirmWait)
	}

	names := allQueueNames()

	if len(fake.queues) != len(names) || len(fake.exchanges) != 1+len(names) {
		t.Fatalf(
			"topology queues=%d exchanges=%d, want %d/%d",
			len(fake.queues),
			len(fake.exchanges),
			len(names),
			1+len(names),
		)
	}

	if fake.qosCount != 0 {
		t.Fatalf("publisher-only prepare must not set Qos, got %d", fake.qosCount)
	}
}

func TestDeclareAndPublisherErrorPaths(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name      string
		make      func(err error) *fakeTopo
		run       func(*fakeTopo) error
		checkExch bool
	}{
		{
			name:      "publisher confirm",
			make:      func(err error) *fakeTopo { return &fakeTopo{confirmErr: err} },
			run:       func(f *fakeTopo) error { return broker.PreparePublisher(f) },
			checkExch: true,
		},
		{
			name: "publisher exchange",
			make: func(err error) *fakeTopo { return &fakeTopo{exchangeErr: err} },
			run:  func(f *fakeTopo) error { return broker.PreparePublisher(f) },
		},
		{
			name: "declare queue",
			make: func(err error) *fakeTopo { return &fakeTopo{queueErr: err} },
			run:  func(f *fakeTopo) error { return broker.Declare(f) },
		},
		{
			name: "declare bind",
			make: func(err error) *fakeTopo { return &fakeTopo{bindErr: err} },
			run:  func(f *fakeTopo) error { return broker.Declare(f) },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			want := errors.New(tc.name)
			fake := tc.make(want)

			err := tc.run(fake)
			if !errors.Is(err, want) {
				t.Fatalf("err = %v", err)
			}

			if tc.checkExch && len(fake.exchanges) != 0 {
				t.Fatal("declare must not run when confirm.select fails")
			}
		})
	}
}

func allQueueNames() []string {
	delays := domain.DelayQueues()
	out := make([]string, 0, 2+len(delays))
	out = append(out, broker.QueueJobs, domain.QueueDLQ)

	return append(out, delays...)
}
