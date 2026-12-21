package broker_test

import (
	"context"
	"errors"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/broker"
)

type fakeSessionConn struct {
	channelErr  error
	closeErr    error
	channels    []*fakeSessionChannel
	closeNotify []chan *amqp.Error
	nextChIdx   int
	mu          sync.Mutex
	closed      atomic.Bool
}

type fakeSessionChannel struct {
	confirmErr  error
	qosErr      error
	consumeErr  error
	closeErr    error
	deliveries  chan amqp.Delivery
	cancelTag   string
	returns     []chan amqp.Return
	closeNotify []chan *amqp.Error
	qosCount    int
	mu          sync.Mutex
	confirmed   bool
	declared    bool
	canceled    bool
	closed      atomic.Bool
}

const testAMQPURI = "amqp://" + "guest:guest" + "@127.0.0.1:5672/"

func newFakeSessionChannel() *fakeSessionChannel {
	return new(fakeSessionChannel{
		deliveries: make(chan amqp.Delivery, 4),
	})
}

func (conn *fakeSessionConn) Channel() (broker.SessionChannelForTest, error) {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	if conn.channelErr != nil {
		return nil, conn.channelErr
	}

	if conn.nextChIdx < len(conn.channels) {
		ch := conn.channels[conn.nextChIdx]
		conn.nextChIdx++

		return ch, nil
	}

	ch := newFakeSessionChannel()
	conn.channels = append(conn.channels, ch)
	conn.nextChIdx++

	return ch, nil
}

func registerCloseNotify(
	mu *sync.Mutex,
	closed *atomic.Bool,
	list *[]chan *amqp.Error,
	receiver chan *amqp.Error,
) chan *amqp.Error {
	mu.Lock()
	defer mu.Unlock()

	if closed.Load() {
		close(receiver)

		return receiver
	}

	*list = append(*list, receiver)

	return receiver
}

func closeNotifyAll(notifies []chan *amqp.Error, amqpErr *amqp.Error) {
	for _, ch := range notifies {
		if amqpErr != nil {
			ch <- amqpErr
		}

		close(ch)
	}
}

func (conn *fakeSessionConn) NotifyClose(receiver chan *amqp.Error) chan *amqp.Error {
	return registerCloseNotify(&conn.mu, &conn.closed, &conn.closeNotify, receiver)
}

func (conn *fakeSessionConn) IsClosed() bool {
	return conn.closed.Load()
}

func (conn *fakeSessionConn) Close() error {
	return conn.shutdown(nil, false)
}

func (conn *fakeSessionConn) drop(amqpErr *amqp.Error) {
	_ = conn.shutdown(amqpErr, true)
}

func (conn *fakeSessionConn) shutdown(amqpErr *amqp.Error, dropChannels bool) error {
	conn.mu.Lock()
	already := conn.closed.Swap(true)
	notifies := conn.closeNotify
	conn.closeNotify = nil
	closeErr := conn.closeErr
	var channels []*fakeSessionChannel
	if dropChannels {
		channels = slices.Clone(conn.channels)
	}
	conn.mu.Unlock()

	for _, ch := range channels {
		ch.drop(amqpErr)
	}

	if !already {
		closeNotifyAll(notifies, amqpErr)
	}

	return closeErr
}

func (ch *fakeSessionChannel) Confirm(_ bool) error {
	ch.mu.Lock()
	defer ch.mu.Unlock()

	if ch.confirmErr != nil {
		return ch.confirmErr
	}

	ch.confirmed = true

	return nil
}

func (ch *fakeSessionChannel) ExchangeDeclare(_, _ string, _, _, _, _ bool, _ amqp.Table) error {
	ch.mu.Lock()
	defer ch.mu.Unlock()

	ch.declared = true

	return nil
}

func (ch *fakeSessionChannel) QueueDeclare(name string, _, _, _, _ bool, _ amqp.Table) (amqp.Queue, error) {
	return amqp.Queue{Name: name}, nil
}

func (ch *fakeSessionChannel) QueueBind(_, _, _ string, _ bool, _ amqp.Table) error {
	return nil
}

func (ch *fakeSessionChannel) Qos(count, _ int, _ bool) error {
	ch.mu.Lock()
	defer ch.mu.Unlock()

	if ch.qosErr != nil {
		return ch.qosErr
	}

	ch.qosCount = count

	return nil
}

func (ch *fakeSessionChannel) PublishWithDeferredConfirmWithContext(
	_ context.Context,
	_, _ string,
	_, _ bool,
	_ amqp.Publishing,
) (*amqp.DeferredConfirmation, error) {
	if ch.closed.Load() {
		return nil, amqp.ErrClosed
	}

	return nil, errors.New("not used directly")
}

func (ch *fakeSessionChannel) NotifyClose(receiver chan *amqp.Error) chan *amqp.Error {
	return registerCloseNotify(&ch.mu, &ch.closed, &ch.closeNotify, receiver)
}

func (ch *fakeSessionChannel) NotifyReturn(c chan amqp.Return) chan amqp.Return {
	ch.mu.Lock()
	defer ch.mu.Unlock()

	if ch.closed.Load() {
		close(c)

		return c
	}

	ch.returns = append(ch.returns, c)

	return c
}

func (ch *fakeSessionChannel) Consume(_, _ string, _, _, _, _ bool, _ amqp.Table) (<-chan amqp.Delivery, error) {
	ch.mu.Lock()
	defer ch.mu.Unlock()

	if ch.consumeErr != nil {
		return nil, ch.consumeErr
	}

	return ch.deliveries, nil
}

func (ch *fakeSessionChannel) Cancel(tag string, _ bool) error {
	ch.mu.Lock()
	defer ch.mu.Unlock()

	ch.cancelTag = tag
	if !ch.canceled {
		ch.canceled = true
		close(ch.deliveries)
	}

	return nil
}

func (ch *fakeSessionChannel) IsClosed() bool {
	return ch.closed.Load()
}

func (ch *fakeSessionChannel) Close() error {
	return ch.shutdown(nil)
}

func (ch *fakeSessionChannel) drop(amqpErr *amqp.Error) {
	_ = ch.shutdown(amqpErr)
}

func (ch *fakeSessionChannel) shutdown(amqpErr *amqp.Error) error {
	ch.mu.Lock()
	already := ch.closed.Swap(true)
	notifies := ch.closeNotify
	ch.closeNotify = nil
	returns := ch.returns
	ch.returns = nil
	canceled := ch.canceled
	ch.canceled = true
	closeErr := ch.closeErr
	ch.mu.Unlock()

	if !already {
		closeNotifyAll(notifies, amqpErr)

		for _, r := range returns {
			close(r)
		}

		if !canceled {
			close(ch.deliveries)
		}
	}

	return closeErr
}

func TestValidateURIAndOpen(t *testing.T) {
	t.Parallel()

	t.Run("empty", func(t *testing.T) {
		t.Parallel()

		err := broker.ValidateURI("")
		if !errors.Is(err, broker.ErrURI) {
			t.Fatalf("err = %v", err)
		}

		_, err = broker.Open("")
		if !errors.Is(err, broker.ErrURI) {
			t.Fatalf("Open = %v", err)
		}

		err = broker.ValidateURI("   ")
		if !errors.Is(err, broker.ErrURI) {
			t.Fatalf("whitespace = %v", err)
		}
	})

	t.Run("invalid scheme", func(t *testing.T) {
		t.Parallel()

		err := broker.ValidateURI("http://localhost:5672/")
		if !errors.Is(err, broker.ErrURI) {
			t.Fatalf("err = %v", err)
		}

		_, err = broker.Open("not-a-uri")
		if !errors.Is(err, broker.ErrURI) {
			t.Fatalf("Open = %v", err)
		}
	})

	t.Run("amqp parses", func(t *testing.T) {
		t.Parallel()

		err := broker.ValidateURI(testAMQPURI)
		if err != nil {
			t.Fatalf("ValidateURI: %v", err)
		}
	})
}

func TestURIAndErrorRedaction(t *testing.T) {
	t.Parallel()

	t.Run("ValidateURI scrubs url.Error with raw password", func(t *testing.T) {
		t.Parallel()

		secret := "s3cr3t%zz"
		err := broker.ValidateURI("amqp://" + "hopper:" + secret + "@broker.internal:5672/")
		if !errors.Is(err, broker.ErrURI) {
			t.Fatalf("err = %v, want ErrURI", err)
		}

		if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "hopper:") {
			t.Fatalf("ValidateURI leaked credential: %v", err)
		}

		if urlErr, ok := errors.AsType[*url.Error](err); ok && urlErr.URL != "" {
			t.Fatalf("url.Error.URL = %q, want empty", urlErr.URL)
		}
	})

	t.Run("ValidateURI redacts scheme userinfo even on non-url error", func(t *testing.T) {
		t.Parallel()

		err := broker.ValidateURI("http://" + "admin:supersecret" + "@broker.internal:5672/")
		if !errors.Is(err, broker.ErrURI) {
			t.Fatalf("err = %v, want ErrURI", err)
		}

		if strings.Contains(err.Error(), "supersecret") || strings.Contains(err.Error(), "admin:") {
			t.Fatalf("ValidateURI leaked credential: %v", err)
		}
	})

	t.Run("ScrubError scrubs nested url.Error and scheme userinfo", func(t *testing.T) {
		t.Parallel()

		inner := new(url.Error{
			Op:  "dial",
			URL: "amqps://" + "user:p@ssword" + "@rabbit.internal:5671/vhost",
			Err: errors.New("connect amqp://" + "svc:topsecret" + "@rabbit.internal:5672/: refused"),
		})

		scrubbed := broker.ScrubError(inner)
		if strings.Contains(scrubbed.Error(), "p@ssword") || strings.Contains(scrubbed.Error(), "topsecret") {
			t.Fatalf("scrubbed error leaked secret: %v", scrubbed)
		}

		if !strings.Contains(scrubbed.Error(), "amqp://[redacted]@rabbit.internal:5672/") {
			t.Fatalf("expected redacted userinfo in %q", scrubbed.Error())
		}
	})

	t.Run("Open scrubs dial error with credentials", func(t *testing.T) {
		t.Parallel()

		_, err := broker.Open("amqp://" + "alice:hunter2secret" + "@127.0.0.1:1/")
		if err == nil {
			t.Fatal("expected dial error")
		}

		if strings.Contains(err.Error(), "hunter2secret") || strings.Contains(err.Error(), "alice:") {
			t.Fatalf("Open leaked credential: %v", err)
		}
	})
}

func TestSessionLifecycleAndReconnect(t *testing.T) {
	t.Parallel()

	t.Run("reconnects on conn and pubCh close with backoff and clean Stop ignores ErrClosed", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			newClosedPub := func() (*fakeSessionChannel, *fakeSessionConn) {
				pub := newFakeSessionChannel()
				pub.closeErr = amqp.ErrClosed

				return pub, newTestConn(amqp.ErrClosed, pub)
			}

			var dialCalls atomic.Int32

			pub1, firstConn := newClosedPub()
			pub2, secondConn := newClosedPub()
			pub3, thirdConn := newClosedPub()

			sess := broker.NewSessionWithDial(broker.SessionConfig{
				URI:            testAMQPURI,
				ConfirmTimeout: time.Second,
				InitialBackoff: 5 * time.Millisecond,
				MaxBackoff:     15 * time.Millisecond,
			}, func(_ string) (broker.SessionConnForTest, error) {
				n := dialCalls.Add(1)
				switch n {
				case 1:
					return firstConn, nil
				case 2:
					return nil, errors.New("dial amqp://" + "u:secret" + "@127.0.0.1:5672/: refused")
				case 3:
					return secondConn, nil
				default:
					return thirdConn, nil
				}
			})

			if sess.Healthy() {
				t.Fatal("must not be healthy before Start")
			}

			err := sess.Publisher().PublishJob(t.Context(), broker.QueueJobs, testJobID)
			if !errors.Is(err, broker.ErrUnavailable) {
				t.Fatalf("publish before Start = %v, want ErrUnavailable", err)
			}

			if err = sess.Start(t.Context()); err != nil {
				t.Fatalf("Start: %v", err)
			}

			if !sess.Healthy() {
				t.Fatal("initial session not healthy")
			}

			assertPreparedPublisher(t, pub1)

			firstConn.drop(new(amqp.Error{Code: 320, Reason: "CONNECTION_FORCED"}))
			synctest.Wait()

			if dialCalls.Load() != 2 || sess.Healthy() {
				t.Fatalf("expected failed dial #2 in backoff: dials=%d healthy=%v", dialCalls.Load(), sess.Healthy())
			}

			synctest.Sleep(5 * time.Millisecond)

			if dialCalls.Load() != 3 || !sess.Healthy() {
				t.Fatalf("expected reconnect on dial #3: dials=%d healthy=%v", dialCalls.Load(), sess.Healthy())
			}

			assertPreparedPublisher(t, pub2)

			pub2.drop(new(amqp.Error{Code: 404, Reason: "NOT_FOUND"}))
			synctest.Wait()

			if dialCalls.Load() != 4 || !sess.Healthy() {
				t.Fatalf("expected reconnect on dial #4: dials=%d healthy=%v", dialCalls.Load(), sess.Healthy())
			}

			assertPreparedPublisher(t, pub3)

			if err = sess.Stop(t.Context()); err != nil {
				t.Fatalf("Stop: %v", err)
			}

			if sess.Healthy() {
				t.Fatal("must be unhealthy after Stop")
			}

			if err = sess.Stop(t.Context()); err != nil {
				t.Fatalf("second Stop: %v", err)
			}

			err = sess.Publisher().PublishJob(t.Context(), broker.QueueJobs, testJobID)
			if !errors.Is(err, broker.ErrUnavailable) {
				t.Fatalf("publish after Stop = %v, want ErrUnavailable", err)
			}
		})
	})

	t.Run("consumer deliveries survive reconnect and CancelConsumer closes Deliveries", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			var dialCalls atomic.Int32

			pub1 := newFakeSessionChannel()
			sub1 := newFakeSessionChannel()
			pub2 := newFakeSessionChannel()
			sub2 := newFakeSessionChannel()

			conn1 := newTestConn(amqp.ErrClosed, pub1, sub1)
			conn2 := newTestConn(amqp.ErrClosed, pub2, sub2)

			sess := broker.NewSessionWithDial(broker.SessionConfig{
				URI:            testAMQPURI,
				ConfirmTimeout: time.Second,
				InitialBackoff: 5 * time.Millisecond,
				MaxBackoff:     10 * time.Millisecond,
				Consume:        true,
				Prefetch:       2,
				ConsumerTag:    "worker-1",
			}, func(_ string) (broker.SessionConnForTest, error) {
				if dialCalls.Add(1) == 1 {
					return conn1, nil
				}

				return conn2, nil
			})

			if err := sess.Start(t.Context()); err != nil {
				t.Fatalf("Start: %v", err)
			}

			if sub1.qosCount != 2 {
				t.Fatalf("qosCount = %d, want 2", sub1.qosCount)
			}

			sub1.deliveries <- amqp.Delivery{Body: []byte("first")}
			assertRecvDelivery(t, sess.Deliveries(), "first")

			sub1.drop(new(amqp.Error{Code: 500, Reason: "sub drop"}))
			synctest.Wait()

			if dialCalls.Load() != 2 || !sess.Healthy() {
				t.Fatalf("expected reconnect on dial #2: dials=%d healthy=%v", dialCalls.Load(), sess.Healthy())
			}

			sub2.deliveries <- amqp.Delivery{Body: []byte("second")}
			assertRecvDelivery(t, sess.Deliveries(), "second")

			if err := sess.CancelConsumer(""); err != nil {
				t.Fatalf("CancelConsumer: %v", err)
			}

			if sub2.cancelTag != "worker-1" {
				t.Fatalf("cancelTag = %q, want worker-1", sub2.cancelTag)
			}

			if _, open := <-sess.Deliveries(); open {
				t.Fatal("expected Deliveries to close after CancelConsumer")
			}

			if !sess.Healthy() {
				t.Fatal("publisher session must stay healthy during consumer drain")
			}

			if err := sess.Stop(t.Context()); err != nil {
				t.Fatalf("Stop: %v", err)
			}
		})
	})

	t.Run("start errors and nil guards", func(t *testing.T) {
		t.Parallel()

		var nilSess *broker.Session
		if nilSess.Healthy() || nilSess.Publisher() != nil || nilSess.Deliveries() != nil {
			t.Fatal("nil session getters must be safe")
		}

		if err := nilSess.Start(t.Context()); !errors.Is(err, broker.ErrUnavailable) {
			t.Fatalf("nil Start = %v", err)
		}

		if err := nilSess.Stop(t.Context()); err != nil {
			t.Fatalf("nil Stop = %v", err)
		}

		if err := nilSess.CancelConsumer(""); err != nil {
			t.Fatalf("nil CancelConsumer = %v", err)
		}

		badURI := broker.NewSession(broker.SessionConfig{URI: "amqp://" + "u:p%zz" + "@127.0.0.1:5672/"})
		err := badURI.Start(t.Context())
		if !errors.Is(err, broker.ErrURI) || strings.Contains(err.Error(), "p%zz") {
			t.Fatalf("bad URI Start = %v", err)
		}

		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()

		canceledSess := broker.NewSession(broker.SessionConfig{URI: testAMQPURI})
		if err = canceledSess.Start(canceledCtx); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled Start = %v", err)
		}

		pubCh := newFakeSessionChannel()
		conn := newTestConn(nil, pubCh)
		doubleSess := broker.NewSessionWithDial(broker.SessionConfig{
			URI: testAMQPURI,
		}, func(_ string) (broker.SessionConnForTest, error) {
			return conn, nil
		})

		if err = doubleSess.Start(t.Context()); err != nil {
			t.Fatalf("first Start: %v", err)
		}

		if err = doubleSess.Start(t.Context()); !errors.Is(err, broker.ErrAlreadyStarted) {
			t.Fatalf("second Start = %v, want ErrAlreadyStarted", err)
		}

		if err = doubleSess.Stop(t.Context()); err != nil {
			t.Fatalf("Stop: %v", err)
		}

		if err = doubleSess.Start(t.Context()); !errors.Is(err, broker.ErrUnavailable) {
			t.Fatalf("Start after Stop = %v, want ErrUnavailable", err)
		}
	})

	t.Run("connect closes partial resources on error", func(t *testing.T) {
		t.Parallel()

		wantErr := errors.New("boom")
		cases := [...]struct {
			setup   func() (*fakeSessionConn, []*fakeSessionChannel)
			name    string
			consume bool
		}{
			{
				name: "publisher channel open error",
				setup: func() (*fakeSessionConn, []*fakeSessionChannel) {
					return new(fakeSessionConn{channelErr: wantErr}), nil
				},
			},
			{
				name: "publisher confirm error",
				setup: func() (*fakeSessionConn, []*fakeSessionChannel) {
					pub := newFakeSessionChannel()
					pub.confirmErr = wantErr

					return newTestConn(nil, pub), []*fakeSessionChannel{pub}
				},
			},
			{
				name:    "consumer qos error",
				consume: true,
				setup: func() (*fakeSessionConn, []*fakeSessionChannel) {
					pub := newFakeSessionChannel()
					sub := newFakeSessionChannel()
					sub.qosErr = wantErr

					return newTestConn(nil, pub, sub), []*fakeSessionChannel{pub, sub}
				},
			},
			{
				name:    "consumer consume error",
				consume: true,
				setup: func() (*fakeSessionConn, []*fakeSessionChannel) {
					pub := newFakeSessionChannel()
					sub := newFakeSessionChannel()
					sub.consumeErr = wantErr

					return newTestConn(nil, pub, sub), []*fakeSessionChannel{pub, sub}
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				conn, chs := tc.setup()
				sess := broker.NewSessionWithDial(broker.SessionConfig{
					URI:     testAMQPURI,
					Consume: tc.consume,
				}, func(_ string) (broker.SessionConnForTest, error) {
					return conn, nil
				})

				err := sess.Start(t.Context())
				if !errors.Is(err, wantErr) {
					t.Fatalf("Start() err = %v, want %v", err, wantErr)
				}

				if !conn.IsClosed() {
					t.Fatal("expected connection to be closed on connect error")
				}

				for idx, ch := range chs {
					if !ch.IsClosed() {
						t.Fatalf("expected channel %d to be closed on connect error", idx)
					}
				}
			})
		}
	})
}

func newTestConn(closeErr error, channels ...*fakeSessionChannel) *fakeSessionConn {
	return new(fakeSessionConn{
		channels: channels,
		closeErr: closeErr,
	})
}

func assertPreparedPublisher(t *testing.T, ch *fakeSessionChannel) {
	t.Helper()

	if !ch.confirmed || !ch.declared || len(ch.returns) != 1 {
		t.Fatalf("publisher not prepared: confirmed=%v declared=%v returns=%d",
			ch.confirmed, ch.declared, len(ch.returns))
	}
}

func assertRecvDelivery(t *testing.T, ch <-chan amqp.Delivery, want string) {
	t.Helper()

	got, open := <-ch
	if !open {
		t.Fatalf("deliveries closed, want %q", want)
	}

	if string(got.Body) != want {
		t.Fatalf("delivery = %q, want %q", got.Body, want)
	}
}

func startBenchConsumerSession(b *testing.B) (*broker.Session, *fakeSessionChannel) {
	b.Helper()

	pub := newFakeSessionChannel()
	sub := newFakeSessionChannel()
	conn := newTestConn(amqp.ErrClosed, pub, sub)

	sess := broker.NewSessionWithDial(broker.SessionConfig{
		URI:     testAMQPURI,
		Log:     zap.NewNop(),
		Consume: true,
	}, func(_ string) (broker.SessionConnForTest, error) {
		return conn, nil
	})

	if err := sess.Start(b.Context()); err != nil {
		b.Fatalf("Start: %v", err)
	}
	b.Cleanup(func() {
		_ = sess.Stop(context.WithoutCancel(b.Context()))
	})

	return sess, sub
}

func BenchmarkNewSession(b *testing.B) {
	log := zap.NewNop()

	b.Run("publisher_only", func(b *testing.B) {
		b.ReportAllocs()

		for b.Loop() {
			sess := broker.NewSession(broker.SessionConfig{
				URI: testAMQPURI,
				Log: log,
			})
			if sess.Publisher() == nil {
				b.Fatal("nil publisher")
			}
		}
	})

	b.Run("consumer", func(b *testing.B) {
		b.ReportAllocs()

		for b.Loop() {
			sess := broker.NewSession(broker.SessionConfig{
				URI:     testAMQPURI,
				Log:     log,
				Consume: true,
			})
			if sess.Publisher() == nil {
				b.Fatal("nil publisher")
			}
		}
	})
}

func BenchmarkSessionHealthy(b *testing.B) {
	sess, _ := startBenchConsumerSession(b)

	b.Run("serial", func(b *testing.B) {
		b.ReportAllocs()

		for b.Loop() {
			if !sess.Healthy() {
				b.Fatal("expected healthy")
			}
		}
	})

	b.Run("parallel", func(b *testing.B) {
		b.ReportAllocs()

		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if !sess.Healthy() {
					b.Fatal("expected healthy")
				}
			}
		})
	})
}

func BenchmarkSessionPublishUnavailable(b *testing.B) {
	sess := broker.NewSession(broker.SessionConfig{
		URI: testAMQPURI,
		Log: zap.NewNop(),
	})
	pub := sess.Publisher()
	ctx := b.Context()

	b.ReportAllocs()

	for b.Loop() {
		err := pub.PublishJob(ctx, broker.QueueJobs, testJobID)
		if !errors.Is(err, broker.ErrUnavailable) {
			b.Fatalf("err = %v, want ErrUnavailable", err)
		}
	}
}

func BenchmarkSessionDeliveriesForward(b *testing.B) {
	sess, sub := startBenchConsumerSession(b)

	out := sess.Deliveries()
	msg := amqp.Delivery{Body: []byte("bench")}

	b.ReportAllocs()

	for b.Loop() {
		sub.deliveries <- msg
		<-out
	}
}

func BenchmarkSessionStopUnstarted(b *testing.B) {
	sess := broker.NewSession(broker.SessionConfig{
		URI: testAMQPURI,
		Log: zap.NewNop(),
	})
	ctx := b.Context()

	b.ReportAllocs()

	for b.Loop() {
		if err := sess.Stop(ctx); err != nil {
			b.Fatalf("Stop: %v", err)
		}
	}
}
