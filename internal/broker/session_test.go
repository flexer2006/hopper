package broker_test

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/flexer2006/hopper/internal/broker"
)

type fakeSessionConn struct {
	channelErr  error
	closeErr    error
	channels    []*fakeSessionChannel
	closeNotify []chan *amqp.Error
	nextChIdx   int
	mu          sync.Mutex
	closed      bool
}

type fakeSessionChannel struct {
	publishErr  error
	confirmErr  error
	qosErr      error
	consumeErr  error
	cancelErr   error
	closeErr    error
	deliveries  chan amqp.Delivery
	cancelTag   string
	returns     []chan amqp.Return
	closeNotify []chan *amqp.Error
	qosCount    int
	mu          sync.Mutex
	confirmed   bool
	declared    bool
	closed      bool
	canceled    bool
}

func newFakeSessionChannel() *fakeSessionChannel {
	return &fakeSessionChannel{
		deliveries: make(chan amqp.Delivery, 4),
	}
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
	closed *bool,
	list *[]chan *amqp.Error,
	receiver chan *amqp.Error,
) chan *amqp.Error {
	mu.Lock()
	defer mu.Unlock()

	if *closed {
		close(receiver)

		return receiver
	}

	*list = append(*list, receiver)

	return receiver
}

func (conn *fakeSessionConn) NotifyClose(receiver chan *amqp.Error) chan *amqp.Error {
	return registerCloseNotify(&conn.mu, &conn.closed, &conn.closeNotify, receiver)
}

func (conn *fakeSessionConn) IsClosed() bool {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	return conn.closed
}

func (conn *fakeSessionConn) Close() error {
	conn.mu.Lock()
	already := conn.closed
	conn.closed = true
	notifies := conn.closeNotify
	conn.closeNotify = nil
	closeErr := conn.closeErr
	conn.mu.Unlock()

	if !already {
		for _, ch := range notifies {
			close(ch)
		}
	}

	return closeErr
}

func (conn *fakeSessionConn) drop(amqpErr *amqp.Error) {
	conn.mu.Lock()
	already := conn.closed
	conn.closed = true
	notifies := conn.closeNotify
	conn.closeNotify = nil
	channels := append([]*fakeSessionChannel(nil), conn.channels...)
	conn.mu.Unlock()

	for _, ch := range channels {
		ch.drop(amqpErr)
	}

	if !already {
		for _, ch := range notifies {
			if amqpErr != nil {
				ch <- amqpErr
			}

			close(ch)
		}
	}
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
	ch.mu.Lock()
	closed := ch.closed
	pubErr := ch.publishErr
	ch.mu.Unlock()

	if closed {
		return nil, amqp.ErrClosed
	}

	if pubErr != nil {
		return nil, pubErr
	}

	return nil, errors.New("not used directly")
}

func (ch *fakeSessionChannel) NotifyClose(receiver chan *amqp.Error) chan *amqp.Error {
	return registerCloseNotify(&ch.mu, &ch.closed, &ch.closeNotify, receiver)
}

func (ch *fakeSessionChannel) NotifyReturn(c chan amqp.Return) chan amqp.Return {
	ch.mu.Lock()
	defer ch.mu.Unlock()

	if ch.closed {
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

	if ch.cancelErr != nil {
		return ch.cancelErr
	}

	ch.cancelTag = tag
	if !ch.canceled {
		ch.canceled = true
		close(ch.deliveries)
	}

	return nil
}

func (ch *fakeSessionChannel) IsClosed() bool {
	ch.mu.Lock()
	defer ch.mu.Unlock()

	return ch.closed
}

func (ch *fakeSessionChannel) Close() error {
	ch.mu.Lock()
	already := ch.closed
	ch.closed = true
	notifies := ch.closeNotify
	ch.closeNotify = nil
	returns := ch.returns
	ch.returns = nil
	canceled := ch.canceled
	ch.canceled = true
	closeErr := ch.closeErr
	ch.mu.Unlock()

	if !already {
		for _, c := range notifies {
			close(c)
		}

		for _, r := range returns {
			close(r)
		}

		if !canceled {
			close(ch.deliveries)
		}
	}

	return closeErr
}

func (ch *fakeSessionChannel) drop(amqpErr *amqp.Error) {
	ch.mu.Lock()
	already := ch.closed
	ch.closed = true
	notifies := ch.closeNotify
	ch.closeNotify = nil
	returns := ch.returns
	ch.returns = nil
	canceled := ch.canceled
	ch.canceled = true
	ch.mu.Unlock()

	if !already {
		for _, c := range notifies {
			if amqpErr != nil {
				c <- amqpErr
			}

			close(c)
		}

		for _, r := range returns {
			close(r)
		}

		if !canceled {
			close(ch.deliveries)
		}
	}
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

		err := broker.ValidateURI("amqp://" + "guest:guest" + "@127.0.0.1:5672/")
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

	t.Run("ScrubErrorForTest scrubs nested url.Error and scheme userinfo", func(t *testing.T) {
		t.Parallel()

		inner := &url.Error{
			Op:  "dial",
			URL: "amqps://" + "user:p@ssword" + "@rabbit.internal:5671/vhost",
			Err: errors.New("connect amqp://" + "svc:topsecret" + "@rabbit.internal:5672/: refused"),
		}

		scrubbed := broker.ScrubErrorForTest(inner)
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

	testURI := "amqp://" + "guest:guest" + "@127.0.0.1:5672/"

	t.Run("reconnects on conn and pubCh close with backoff and clean Stop ignores ErrClosed", func(t *testing.T) {
		t.Parallel()

		var dialCalls atomic.Int32
		var firstConn, secondConn, thirdConn *fakeSessionConn

		pub1 := newFakeSessionChannel()
		pub1.closeErr = amqp.ErrClosed

		pub2 := newFakeSessionChannel()
		pub2.closeErr = amqp.ErrClosed

		pub3 := newFakeSessionChannel()
		pub3.closeErr = amqp.ErrClosed

		firstConn = &fakeSessionConn{channels: []*fakeSessionChannel{pub1}, closeErr: amqp.ErrClosed}
		secondConn = &fakeSessionConn{channels: []*fakeSessionChannel{pub2}, closeErr: amqp.ErrClosed}
		thirdConn = &fakeSessionConn{channels: []*fakeSessionChannel{pub3}, closeErr: amqp.ErrClosed}

		sess := broker.NewSessionWithDialForTest(broker.SessionConfig{
			URI:            testURI,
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

		if !sess.Healthy() || !pub1.confirmed || !pub1.declared || len(pub1.returns) != 1 {
			t.Fatalf("initial session not prepared: healthy=%v confirmed=%v declared=%v returns=%d",
				sess.Healthy(), pub1.confirmed, pub1.declared, len(pub1.returns))
		}

		firstConn.drop(&amqp.Error{Code: 320, Reason: "CONNECTION_FORCED"})

		waitUntil(t, 2*time.Second, func() bool {
			return dialCalls.Load() >= 3 && sess.Healthy()
		})

		if !pub2.confirmed || !pub2.declared || len(pub2.returns) != 1 {
			t.Fatalf("reconnected pub2 not prepared: confirmed=%v declared=%v returns=%d",
				pub2.confirmed, pub2.declared, len(pub2.returns))
		}

		pub2.drop(&amqp.Error{Code: 404, Reason: "NOT_FOUND"})

		waitUntil(t, 2*time.Second, func() bool {
			return dialCalls.Load() >= 4 && sess.Healthy()
		})

		if !pub3.confirmed || !pub3.declared || len(pub3.returns) != 1 {
			t.Fatalf("reconnected pub3 not prepared: confirmed=%v declared=%v returns=%d",
				pub3.confirmed, pub3.declared, len(pub3.returns))
		}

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

	t.Run("consumer deliveries survive reconnect and CancelConsumer closes Deliveries", func(t *testing.T) {
		t.Parallel()

		var dialCalls atomic.Int32

		pub1 := newFakeSessionChannel()
		sub1 := newFakeSessionChannel()
		pub2 := newFakeSessionChannel()
		sub2 := newFakeSessionChannel()

		conn1 := &fakeSessionConn{channels: []*fakeSessionChannel{pub1, sub1}, closeErr: amqp.ErrClosed}
		conn2 := &fakeSessionConn{channels: []*fakeSessionChannel{pub2, sub2}, closeErr: amqp.ErrClosed}

		sess := broker.NewSessionWithDialForTest(broker.SessionConfig{
			URI:            testURI,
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

		select {
		case got := <-sess.Deliveries():
			if string(got.Body) != "first" {
				t.Fatalf("first delivery = %q", got.Body)
			}
		case <-time.After(time.Second):
			t.Fatal("timeout waiting for first delivery")
		}

		sub1.drop(&amqp.Error{Code: 500, Reason: "sub drop"})

		waitUntil(t, 2*time.Second, func() bool {
			return dialCalls.Load() >= 2 && sess.Healthy()
		})

		sub2.deliveries <- amqp.Delivery{Body: []byte("second")}

		select {
		case got := <-sess.Deliveries():
			if string(got.Body) != "second" {
				t.Fatalf("second delivery = %q", got.Body)
			}
		case <-time.After(time.Second):
			t.Fatal("timeout waiting for second delivery after reconnect")
		}

		if err := sess.CancelConsumer(""); err != nil {
			t.Fatalf("CancelConsumer: %v", err)
		}

		if sub2.cancelTag != "worker-1" {
			t.Fatalf("cancelTag = %q, want worker-1", sub2.cancelTag)
		}

		select {
		case _, open := <-sess.Deliveries():
			if open {
				t.Fatal("expected Deliveries to close after CancelConsumer")
			}
		case <-time.After(time.Second):
			t.Fatal("timeout waiting for Deliveries to close")
		}

		if !sess.Healthy() {
			t.Fatal("publisher session must stay healthy during consumer drain")
		}

		if err := sess.Stop(t.Context()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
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

		canceledSess := broker.NewSession(broker.SessionConfig{URI: testURI})
		if err = canceledSess.Start(canceledCtx); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled Start = %v", err)
		}

		pubCh := newFakeSessionChannel()
		conn := &fakeSessionConn{channels: []*fakeSessionChannel{pubCh}}
		doubleSess := broker.NewSessionWithDialForTest(broker.SessionConfig{
			URI: testURI,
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
}

func waitUntil(t *testing.T, limit time.Duration, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(limit)
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()

	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for condition")
		}

		<-ticker.C
	}
}
