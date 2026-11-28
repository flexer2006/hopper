package broker_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/domain"
)

type stubWaiter struct {
	err   error
	acked bool
}

type blockingWaiter struct {
	entered   chan struct{}
	release   chan struct{}
	enterOnce sync.Once
	acked     bool
}

type publishCall struct {
	exchange string
	key      string
	msg      amqp.Publishing
}

type confirmCall struct {
	exchange, key              string
	mandatory, immediate, seen bool
}

type fakeConfirmChannel struct {
	err      error
	deferred *amqp.DeferredConfirmation
	call     confirmCall
}

func (stub stubWaiter) WaitContext(ctx context.Context) (bool, error) {
	if stub.err != nil {
		return stub.acked, stub.err
	}

	select {
	case <-ctx.Done():
		return false, ctx.Err()

	default:
		return stub.acked, nil
	}
}

func (bw *blockingWaiter) WaitContext(ctx context.Context) (bool, error) {
	if bw.entered != nil {
		bw.enterOnce.Do(func() { close(bw.entered) })
	}

	select {
	case <-bw.release:
		return bw.acked, nil
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

func TestPublishAckNackTimeout(t *testing.T) {
	t.Parallel()

	t.Run("ack", func(t *testing.T) {
		t.Parallel()

		var got publishCall
		pub := broker.NewPublisher(func(
			_ context.Context,
			exchange, key string,
			msg amqp.Publishing,
		) (broker.ConfirmWaiter, error) {
			got = publishCall{exchange: exchange, key: key, msg: msg}

			return stubWaiter{acked: true}, nil
		}, broker.DefaultConfirmTimeout)

		err := pub.PublishJob(t.Context(), broker.QueueJobs, testJobID)
		if err != nil {
			t.Fatalf("PublishJob: %v", err)
		}

		if got.exchange != broker.QueueJobs || got.key != broker.QueueJobs {
			t.Fatalf("routing = %q %q", got.exchange, got.key)
		}

		if got.msg.DeliveryMode != amqp.Persistent || got.msg.ContentType != "application/json" {
			t.Fatalf("publishing = %+v", got.msg)
		}

		if got.msg.Expiration != "" {
			t.Fatal("per-message expiration must not mix with queue TTL")
		}

		id, err := broker.ParseEnqueue(got.msg.Body)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if id != testJobID {
			t.Fatalf("body = %s err=%v", got.msg.Body, err)
		}
	})

	t.Run("delay queue exchange matches queue", func(t *testing.T) {
		t.Parallel()

		delay, err := domain.DelayQueue(1)
		if err != nil {
			t.Fatalf("DelayQueue: %v", err)
		}

		var got publishCall
		pub := broker.NewPublisher(func(
			_ context.Context,
			exchange, key string,
			msg amqp.Publishing,
		) (broker.ConfirmWaiter, error) {
			got = publishCall{exchange: exchange, key: key, msg: msg}

			return stubWaiter{acked: true}, nil
		}, broker.DefaultConfirmTimeout)

		err = pub.PublishJob(t.Context(), delay, testJobID)
		if err != nil {
			t.Fatalf("PublishJob: %v", err)
		}

		if got.exchange != delay || got.key != delay {
			t.Fatalf("routing = %q %q, want %q %q", got.exchange, got.key, delay, delay)
		}
	})

	t.Run("nack AT-DLQ-01", func(t *testing.T) {
		t.Parallel()

		pub := broker.NewPublisher(func(_ context.Context, _, _ string, _ amqp.Publishing,
		) (broker.ConfirmWaiter, error) {
			return stubWaiter{acked: false}, nil
		}, broker.DefaultConfirmTimeout)

		err := pub.Publish(t.Context(), broker.QueueJobs, []byte(`{"job_id":"aaaaaaaaaaaaaaaaaaaaaaaa"}`))
		if !errors.Is(err, broker.ErrNack) {
			t.Fatalf("err = %v, want ErrNack", err)
		}

		if errors.Is(err, broker.ErrConfirmTimeout) {
			t.Fatal("nack must not be timeout")
		}
	})

	t.Run("timeout not nack", func(t *testing.T) {
		t.Parallel()

		pub := broker.NewPublisher(func(_ context.Context, _, _ string, _ amqp.Publishing,
		) (broker.ConfirmWaiter, error) {
			return stubWaiter{err: context.DeadlineExceeded}, nil
		}, broker.DefaultConfirmTimeout)

		err := pub.Publish(t.Context(), broker.QueueJobs, []byte(`{"job_id":"aaaaaaaaaaaaaaaaaaaaaaaa"}`))
		if !errors.Is(err, broker.ErrConfirmTimeout) {
			t.Fatalf("err = %v, want ErrConfirmTimeout", err)
		}

		if errors.Is(err, broker.ErrNack) {
			t.Fatal("timeout must not be nack")
		}
	})

	t.Run("canceled not nack", func(t *testing.T) {
		t.Parallel()

		pub := broker.NewPublisher(func(_ context.Context, _, _ string, _ amqp.Publishing,
		) (broker.ConfirmWaiter, error) {
			return stubWaiter{err: context.Canceled}, nil
		}, broker.DefaultConfirmTimeout)

		err := pub.Publish(t.Context(), broker.QueueJobs, []byte(`{"job_id":"aaaaaaaaaaaaaaaaaaaaaaaa"}`))
		if !errors.Is(err, broker.ErrConfirmTimeout) {
			t.Fatalf("err = %v, want ErrConfirmTimeout", err)
		}
	})
}

func TestPublishErrorPaths(t *testing.T) {
	t.Parallel()

	t.Run("nil publisher", func(t *testing.T) {
		t.Parallel()

		var pub *broker.Publisher

		err := pub.Publish(t.Context(), broker.QueueJobs, nil)
		if !errors.Is(err, broker.ErrNoConfirm) {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("nil publish func", func(t *testing.T) {
		t.Parallel()

		pub := broker.NewPublisher(nil, broker.DefaultConfirmTimeout)
		err := pub.Publish(t.Context(), broker.QueueJobs, nil)
		if !errors.Is(err, broker.ErrNoConfirm) {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("nil waiter", func(t *testing.T) {
		t.Parallel()

		pub := broker.NewPublisher(func(_ context.Context, _, _ string, _ amqp.Publishing,
		) (broker.ConfirmWaiter, error) {
			return nil, nil //nolint:nilnil // AMQP returns a nil waiter when confirm mode is off.
		}, 0)

		err := pub.Publish(t.Context(), broker.QueueJobs, nil)
		if !errors.Is(err, broker.ErrNoConfirm) {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("publish io", func(t *testing.T) {
		t.Parallel()

		want := errors.New("io")
		pub := broker.NewPublisher(func(_ context.Context, _, _ string, _ amqp.Publishing,
		) (broker.ConfirmWaiter, error) {
			return nil, want
		}, broker.DefaultConfirmTimeout)

		err := pub.Publish(t.Context(), broker.QueueJobs, nil)
		if !errors.Is(err, want) {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("wait other", func(t *testing.T) {
		t.Parallel()

		want := errors.New("confirm closed")
		pub := broker.NewPublisher(func(_ context.Context, _, _ string, _ amqp.Publishing,
		) (broker.ConfirmWaiter, error) {
			return stubWaiter{err: want}, nil
		}, broker.DefaultConfirmTimeout)

		err := pub.Publish(t.Context(), broker.QueueJobs, nil)
		if !errors.Is(err, want) {
			t.Fatalf("err = %v", err)
		}

		if errors.Is(err, broker.ErrNack) || errors.Is(err, broker.ErrConfirmTimeout) {
			t.Fatal("closed confirm is not nack/timeout")
		}
	})

	t.Run("invalid job", func(t *testing.T) {
		t.Parallel()

		pub := broker.NewPublisher(func(_ context.Context, _, _ string, _ amqp.Publishing,
		) (broker.ConfirmWaiter, error) {
			t.Fatal("must not publish")

			return nil, broker.ErrNoConfirm
		}, broker.DefaultConfirmTimeout)

		err := pub.PublishJob(t.Context(), broker.QueueJobs, "nope")
		if !errors.Is(err, broker.ErrInvalidJobID) {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestPublishDLQValidatesBodyAndTypedHelpers(t *testing.T) {
	t.Parallel()

	var (
		key  string
		body []byte
	)

	pub := broker.NewPublisher(func(
		_ context.Context,
		_, routing string,
		msg amqp.Publishing,
	) (broker.ConfirmWaiter, error) {
		key = routing
		body = msg.Body

		return stubWaiter{acked: true}, nil
	}, broker.DefaultConfirmTimeout)

	ghostBody, err := broker.MarshalGhostDLQ(testJobID)
	if err != nil {
		t.Fatalf("ghost: %v", err)
	}

	err = pub.PublishDLQ(t.Context(), ghostBody)
	if err != nil {
		t.Fatalf("PublishDLQ: %v", err)
	}

	if key != domain.QueueDLQ {
		t.Fatalf("queue = %s", key)
	}

	err = pub.PublishDLQ(t.Context(), []byte(`{"reason":"nope"}`))
	if err == nil {
		t.Fatal("invalid dlq must not publish")
	}

	if err = pub.PublishKnownDLQ(t.Context(), testJobID, 2, "terminal_http"); err != nil {
		t.Fatalf("PublishKnownDLQ: %v", err)
	}

	parsed, err := broker.ParseDLQ(body)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if parsed.JobID != testJobID ||
		parsed.Reason != "terminal_http" || parsed.Cycle == nil || *parsed.Cycle != 2 {
		t.Fatalf("known dlq = %+v err=%v", parsed, err)
	}

	if err = pub.PublishKnownDLQ(t.Context(), "bad", 0, "terminal_http"); !errors.Is(err, broker.ErrInvalidJobID) {
		t.Fatalf("invalid known dlq = %v", err)
	}

	if err = pub.PublishGhostDLQ(t.Context(), testJobID); err != nil {
		t.Fatalf("PublishGhostDLQ: %v", err)
	}

	parsed, err = broker.ParseDLQ(body)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if parsed.JobID != testJobID || parsed.Reason != "missing_document" {
		t.Fatalf("ghost dlq = %+v err=%v", parsed, err)
	}

	if err = pub.PublishGhostDLQ(t.Context(), "bad"); !errors.Is(err, broker.ErrInvalidJobID) {
		t.Fatalf("invalid ghost dlq = %v", err)
	}

	if err = pub.PublishMalformedDLQ(t.Context(), []byte(`{bad`)); err != nil {
		t.Fatalf("PublishMalformedDLQ: %v", err)
	}

	parsed, err = broker.ParseDLQ(body)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if parsed.Reason != "malformed_message" || parsed.BodySize == nil || *parsed.BodySize != 4 {
		t.Fatalf("malformed dlq = %+v err=%v", parsed, err)
	}
}

func TestPublishMutexSerializesWait(t *testing.T) {
	t.Parallel()

	var inflight atomic.Int32
	var peak atomic.Int32

	pub := broker.NewPublisher(func(
		_ context.Context,
		_, _ string,
		_ amqp.Publishing,
	) (broker.ConfirmWaiter, error) {
		current := inflight.Add(1)
		defer inflight.Add(-1)

		for {
			seen := peak.Load()
			if current <= seen || peak.CompareAndSwap(seen, current) {
				break
			}
		}

		return stubWaiter{acked: true}, nil
	}, broker.DefaultConfirmTimeout)

	const workers = 32

	var waitGroup sync.WaitGroup

	for range workers {
		waitGroup.Go(func() {
			err := pub.PublishJob(t.Context(), broker.QueueJobs, testJobID)
			if err != nil {
				t.Errorf("PublishJob: %v", err)
			}
		})
	}

	waitGroup.Wait()

	if peak.Load() != 1 {
		t.Fatalf("peak inflight = %d, want 1 (publish semaphore)", peak.Load())
	}
}

func TestPublishSemaphoreCtxCancelAndTimeout(t *testing.T) {
	t.Parallel()

	waiter := &blockingWaiter{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		acked:   true,
	}

	pub := broker.NewPublisher(func(_ context.Context, _, _ string, _ amqp.Publishing,
	) (broker.ConfirmWaiter, error) {
		return waiter, nil
	}, 200*time.Millisecond)

	firstDone := make(chan error, 1)

	go func() {
		firstDone <- pub.PublishJob(t.Context(), broker.QueueJobs, testJobID)
	}()

	<-waiter.entered

	cancelCtx, cancel := context.WithCancel(t.Context())
	cancel()

	start := time.Now()
	err := pub.PublishJob(cancelCtx, broker.QueueJobs, testJobID)
	elapsed := time.Since(start)

	if !errors.Is(err, broker.ErrConfirmTimeout) || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled waiter err = %v, want ErrConfirmTimeout wrapping context.Canceled", err)
	}

	if elapsed > 50*time.Millisecond {
		t.Fatalf("canceled waiter blocked %v on semaphore", elapsed)
	}

	shortCtx, shortCancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer shortCancel()

	err = pub.PublishJob(shortCtx, broker.QueueJobs, testJobID)
	if !errors.Is(err, broker.ErrConfirmTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timed out waiter err = %v, want ErrConfirmTimeout wrapping context.DeadlineExceeded", err)
	}

	close(waiter.release)
	if err = <-firstDone; err != nil {
		t.Fatalf("first caller err = %v, want nil", err)
	}
}

func TestPublishNotifyReturnReturnsErrUnroutable(t *testing.T) {
	t.Parallel()

	t.Run("return before confirm ack", func(t *testing.T) {
		t.Parallel()

		retCh := make(chan amqp.Return, 2)
		pub := broker.NewReturningPublisherForTest(func(_ context.Context, _, _ string, _ amqp.Publishing,
		) (broker.ConfirmWaiter, error) {
			retCh <- amqp.Return{
				ReplyCode:  312,
				ReplyText:  "NO_ROUTE",
				Exchange:   broker.QueueJobs,
				RoutingKey: broker.QueueJobs,
			}

			return stubWaiter{acked: true}, nil
		}, retCh, broker.DefaultConfirmTimeout)

		err := pub.PublishJob(t.Context(), broker.QueueJobs, testJobID)
		if !errors.Is(err, broker.ErrUnroutable) {
			t.Fatalf("err = %v, want ErrUnroutable", err)
		}
	})

	t.Run("return while confirm blocks", func(t *testing.T) {
		t.Parallel()

		retCh := make(chan amqp.Return, 1)
		waiter := &blockingWaiter{
			entered: make(chan struct{}),
			release: make(chan struct{}),
			acked:   true,
		}
		pub := broker.NewReturningPublisherForTest(func(_ context.Context, _, _ string, _ amqp.Publishing,
		) (broker.ConfirmWaiter, error) {
			return waiter, nil
		}, retCh, broker.DefaultConfirmTimeout)

		go func() {
			<-waiter.entered
			retCh <- amqp.Return{ReplyCode: 312, ReplyText: "NO_ROUTE"}
		}()

		err := pub.PublishJob(t.Context(), broker.QueueJobs, testJobID)
		if !errors.Is(err, broker.ErrUnroutable) {
			t.Fatalf("err = %v, want ErrUnroutable", err)
		}
	})

	t.Run("stale return drained before next publish", func(t *testing.T) {
		t.Parallel()

		retCh := make(chan amqp.Return, 2)
		retCh <- amqp.Return{ReplyCode: 312, ReplyText: "STALE"}

		pub := broker.NewReturningPublisherForTest(func(_ context.Context, _, _ string, _ amqp.Publishing,
		) (broker.ConfirmWaiter, error) {
			return stubWaiter{acked: true}, nil
		}, retCh, broker.DefaultConfirmTimeout)

		err := pub.PublishJob(t.Context(), broker.QueueJobs, testJobID)
		if err != nil {
			t.Fatalf("PublishJob after stale return = %v, want nil", err)
		}
	})

	t.Run("closed return channel falls back to confirm", func(t *testing.T) {
		t.Parallel()

		retCh := make(chan amqp.Return)
		close(retCh)

		pub := broker.NewReturningPublisherForTest(func(_ context.Context, _, _ string, _ amqp.Publishing,
		) (broker.ConfirmWaiter, error) {
			return stubWaiter{acked: true}, nil
		}, retCh, broker.DefaultConfirmTimeout)

		err := pub.PublishJob(t.Context(), broker.QueueJobs, testJobID)
		if err != nil {
			t.Fatalf("PublishJob with closed return channel = %v, want nil", err)
		}
	})
}

func (fake *fakeConfirmChannel) PublishWithDeferredConfirmWithContext(
	_ context.Context,
	exchange, key string,
	mandatory, immediate bool,
	_ amqp.Publishing,
) (*amqp.DeferredConfirmation, error) {
	fake.call = confirmCall{exchange: exchange, key: key, mandatory: mandatory, immediate: immediate, seen: true}

	if fake.err != nil {
		return nil, fake.err
	}

	return fake.deferred, nil
}

func TestPublishConfirmedMandatoryNotImmediate(t *testing.T) {
	t.Parallel()

	fake := &fakeConfirmChannel{deferred: &amqp.DeferredConfirmation{}}

	waiter, err := broker.PublishConfirmed(t.Context(), fake, broker.QueueJobs, broker.QueueJobs, amqp.Publishing{})
	if err != nil {
		t.Fatalf("PublishConfirmed: %v", err)
	}

	if waiter == nil {
		t.Fatal("waiter = nil, want deferred confirmation")
	}

	if !fake.call.seen || fake.call.exchange != broker.QueueJobs || fake.call.key != broker.QueueJobs {
		t.Fatalf("routing = %+v", fake.call)
	}

	if !fake.call.mandatory {
		t.Fatal("mandatory = false, want true (ADR-004 confirm-publish)")
	}

	if fake.call.immediate {
		t.Fatal("immediate = true, want false")
	}
}

func TestPublishConfirmedErrorPaths(t *testing.T) {
	t.Parallel()

	t.Run("nil deferred is no confirm mode", func(t *testing.T) {
		t.Parallel()

		fake := &fakeConfirmChannel{}

		waiter, err := broker.PublishConfirmed(t.Context(), fake, "", broker.QueueJobs, amqp.Publishing{})
		if !errors.Is(err, broker.ErrNoConfirm) {
			t.Fatalf("err = %v, want ErrNoConfirm", err)
		}

		if waiter != nil {
			t.Fatalf("waiter = %v, want nil", waiter)
		}
	})

	t.Run("publish io wrapped", func(t *testing.T) {
		t.Parallel()

		want := errors.New("io")
		fake := &fakeConfirmChannel{err: want}

		_, err := broker.PublishConfirmed(t.Context(), fake, "", broker.QueueJobs, amqp.Publishing{})
		if !errors.Is(err, want) {
			t.Fatalf("err = %v, want %v", err, want)
		}
	})
}

func TestLazyPublisherNilChannelIsUnavailable(t *testing.T) {
	t.Parallel()

	pub := broker.LazyPublisher(func() *amqp.Channel { return nil }, broker.DefaultConfirmTimeout)
	if pub == nil {
		t.Fatal("LazyPublisher = nil")
	}

	err := pub.PublishJob(t.Context(), broker.QueueJobs, testJobID)
	if !errors.Is(err, broker.ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}

	if errors.Is(err, broker.ErrNoConfirm) || errors.Is(err, broker.ErrURI) {
		t.Fatal("unavailable must not alias ErrNoConfirm or ErrURI")
	}

	nilFnPub := broker.LazyPublisher(nil, broker.DefaultConfirmTimeout)
	if err = nilFnPub.PublishJob(t.Context(), broker.QueueJobs, testJobID); !errors.Is(err, broker.ErrUnavailable) {
		t.Fatalf("nil fn err = %v, want ErrUnavailable", err)
	}
}
