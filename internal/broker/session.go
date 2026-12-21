package broker

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/zap"
)

type SessionConfig struct {
	Log                                        *zap.Logger
	URI, ConsumerQueue, ConsumerTag            string
	ConfirmTimeout, InitialBackoff, MaxBackoff time.Duration
	Prefetch                                   int
	Consume                                    bool
}

type Session struct {
	dial                               func(uri string) (sessionConn, error)
	pub                                *Publisher
	log                                *zap.Logger
	stopCh                             chan struct{}
	cancelCh                           chan struct{}
	deliveries                         chan amqp.Delivery
	subUpdates                         chan (<-chan amqp.Delivery)
	active                             atomic.Pointer[sessionActive]
	uri, consumerQueue, consumerTag    string
	wg                                 sync.WaitGroup
	initialBackoff, maxBackoff         time.Duration
	prefetch                           int
	stopOnce, cancelOnce               sync.Once
	mu                                 sync.Mutex
	wantConsumer, starting             bool
	started, stopped, consumerCanceled atomic.Bool
}

type sessionConn interface {
	Channel() (sessionChannel, error)
	NotifyClose(receiver chan *amqp.Error) chan *amqp.Error
	IsClosed() bool
	Close() error
}

type sessionChannel interface {
	topologyChannel
	qosChannel
	confirmChannel
	NotifyClose(receiver chan *amqp.Error) chan *amqp.Error
	NotifyReturn(c chan amqp.Return) chan amqp.Return
	Consume(
		queue, consumer string,
		autoAck, exclusive, noLocal, noWait bool,
		args amqp.Table,
	) (<-chan amqp.Delivery, error)
	Cancel(consumer string, noWait bool) error
	IsClosed() bool
	Close() error
}

type amqpConn struct{ *amqp.Connection }

type sessionActive struct {
	conn  sessionConn
	pubCh sessionChannel
	subCh sessionChannel
	retCh <-chan amqp.Return
}

type sessionBundle struct {
	active     *sessionActive
	connClose  <-chan *amqp.Error
	pubClose   <-chan *amqp.Error
	subClose   <-chan *amqp.Error
	deliveries <-chan amqp.Delivery
}

func NewSession(cfg SessionConfig) *Session {
	if cfg.ConfirmTimeout <= 0 {
		cfg.ConfirmTimeout = DefaultConfirmTimeout
	}

	if cfg.InitialBackoff <= 0 {
		cfg.InitialBackoff = defaultInitialBackoff
	}

	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = defaultMaxBackoff
	}

	cfg.MaxBackoff = max(cfg.MaxBackoff, cfg.InitialBackoff)
	if cfg.Log == nil {
		cfg.Log = zap.NewNop()
	}

	if cfg.Consume || cfg.ConsumerQueue != "" {
		cfg.Consume = true
		cfg.ConsumerQueue = cmp.Or(cfg.ConsumerQueue, QueueJobs)
		cfg.ConsumerTag = cmp.Or(cfg.ConsumerTag, defaultConsumerTag)
		cfg.Prefetch = cmp.Or(cfg.Prefetch, PrefetchCount)
	}

	sess := new(Session{
		uri:            cfg.URI,
		dial:           dialConn,
		log:            cfg.Log,
		initialBackoff: cfg.InitialBackoff,
		maxBackoff:     cfg.MaxBackoff,
		consumerQueue:  cfg.ConsumerQueue,
		consumerTag:    cfg.ConsumerTag,
		prefetch:       cfg.Prefetch,
		wantConsumer:   cfg.Consume,
		stopCh:         make(chan struct{}),
	})

	if cfg.Consume {
		sess.deliveries = make(chan amqp.Delivery)
		sess.subUpdates = make(chan (<-chan amqp.Delivery), 1)
		sess.cancelCh = make(chan struct{})
	}

	sess.pub = newPublisher(sess.publish, cfg.ConfirmTimeout)

	return sess
}

func ValidateURI(uri string) error {
	if strings.TrimSpace(uri) == "" {
		return ErrURI
	}

	_, err := amqp.ParseURI(uri)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrURI, scrubURLError(err))
	}

	return nil
}

func Open(uri string) (*amqp.Connection, error) {
	err := ValidateURI(uri)
	if err != nil {
		return nil, err
	}

	conn, err := amqp.Dial(uri)
	if err != nil {
		return nil, fmt.Errorf("amqp dial: %w", scrubURLError(err))
	}

	return conn, nil
}

func (sess *Session) Start(ctx context.Context) error {
	if sess == nil {
		return ErrUnavailable
	}

	err := sess.beginStart()
	if err != nil {
		return err
	}

	committed := false
	defer func() {
		if !committed {
			sess.mu.Lock()
			sess.starting = false
			sess.mu.Unlock()
		}
	}()

	err = ctx.Err()
	if err != nil {
		return err
	}

	err = ValidateURI(sess.uri)
	if err != nil {
		return err
	}

	bundle, err := sess.connect()
	if err != nil {
		return err
	}

	err = ctx.Err()
	if err != nil {
		return errors.Join(err, bundle.active.close())
	}

	committed = true

	return sess.commitStart(bundle)
}

func (sess *Session) Stop(ctx context.Context) error {
	if sess == nil {
		return nil
	}

	sess.stopOnce.Do(func() {
		sess.stopped.Store(true)
		close(sess.stopCh)
	})

	if sess.wantConsumer {
		sess.cancelOnce.Do(func() { close(sess.cancelCh) })
	}

	wasStarted, closeErr := sess.resetActive(true)
	if !wasStarted {
		return closeErr
	}

	if ctx.Done() == nil {
		sess.wg.Wait()

		return closeErr
	}

	done := make(chan struct{})

	go func() {
		sess.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return closeErr

	case <-ctx.Done():
		return errors.Join(closeErr, ctx.Err())
	}
}

func (sess *Session) Healthy() bool {
	if sess == nil || !sess.started.Load() || sess.stopped.Load() {
		return false
	}

	act := sess.active.Load()
	if act == nil || act.conn == nil || act.conn.IsClosed() || act.pubCh == nil || act.pubCh.IsClosed() {
		return false
	}

	if sess.wantConsumer && !sess.consumerCanceled.Load() {
		return act.subCh != nil && !act.subCh.IsClosed()
	}

	return true
}

func (sess *Session) Publisher() *Publisher {
	if sess == nil {
		return nil
	}

	return sess.pub
}

func (sess *Session) Deliveries() <-chan amqp.Delivery {
	if sess == nil || !sess.wantConsumer {
		return nil
	}

	return sess.deliveries
}

func (sess *Session) CancelConsumer(tag string) error {
	if sess == nil || !sess.wantConsumer {
		return nil
	}

	sess.mu.Lock()
	sess.consumerCanceled.Store(true)
	sess.cancelOnce.Do(func() { close(sess.cancelCh) })
	act := sess.active.Load()
	sess.mu.Unlock()

	if tag == "" {
		tag = sess.consumerTag
	}

	if act == nil || act.subCh == nil {
		return nil
	}

	err := act.subCh.Cancel(tag, false)
	if err != nil && !errors.Is(err, amqp.ErrClosed) {
		return fmt.Errorf("cancel consumer: %w", scrubURLError(err))
	}

	return nil
}

func (conn amqpConn) Channel() (sessionChannel, error) {
	channel, err := conn.Connection.Channel()
	if err != nil {
		return nil, fmt.Errorf("amqp channel: %w", err)
	}

	return channel, nil
}

func dialConn(uri string) (sessionConn, error) {
	conn, err := Open(uri)
	if err != nil {
		return nil, err
	}

	return amqpConn{Connection: conn}, nil
}

func (sess *Session) beginStart() error {
	sess.mu.Lock()
	defer sess.mu.Unlock()

	if sess.stopped.Load() {
		return ErrUnavailable
	}

	if sess.started.Load() || sess.starting {
		return ErrAlreadyStarted
	}

	sess.starting = true

	return nil
}

func (sess *Session) commitStart(bundle sessionBundle) error {
	sess.mu.Lock()
	if sess.stopped.Load() {
		sess.starting = false
		sess.mu.Unlock()

		return errors.Join(ErrUnavailable, bundle.active.close())
	}

	sess.active.Store(bundle.active)
	sess.starting = false
	sess.started.Store(true)

	sess.wg.Go(func() {
		sess.supervise(bundle.connClose, bundle.pubClose, bundle.subClose)
	})

	if sess.wantConsumer {
		sess.wg.Go(func() {
			sess.forwardDeliveries(bundle.deliveries)
		})
	}

	sess.mu.Unlock()

	return nil
}

func (sess *Session) connect() (sessionBundle, error) {
	conn, err := sess.dial(sess.uri)
	if err != nil {
		return sessionBundle{}, scrubURLError(err)
	}

	act := new(sessionActive{conn: conn})

	pubCh, err := conn.Channel()
	if err != nil {
		return sessionBundle{}, failConnect("amqp publisher channel", err, act)
	}

	act.pubCh = pubCh

	err = PreparePublisher(pubCh)
	if err != nil {
		return sessionBundle{}, failConnect("amqp prepare publisher", err, act)
	}

	act.retCh = pubCh.NotifyReturn(make(chan amqp.Return, returnBufferSize))

	bundle := sessionBundle{
		active:    act,
		connClose: conn.NotifyClose(make(chan *amqp.Error, 1)),
		pubClose:  pubCh.NotifyClose(make(chan *amqp.Error, 1)),
	}

	if !sess.wantConsumer || sess.consumerCanceled.Load() {
		return bundle, nil
	}

	return sess.prepareConsumer(bundle)
}

func (sess *Session) prepareConsumer(bundle sessionBundle) (sessionBundle, error) {
	subCh, err := bundle.active.conn.Channel()
	if err != nil {
		return sessionBundle{}, failConnect("amqp consumer channel", err, bundle.active)
	}

	bundle.active.subCh = subCh

	err = SetPrefetch(subCh, sess.prefetch)
	if err != nil {
		return sessionBundle{}, failConnect("amqp consumer qos", err, bundle.active)
	}

	deliveries, err := subCh.Consume(sess.consumerQueue, sess.consumerTag, false, false, false, false, nil)
	if err != nil {
		return sessionBundle{}, failConnect("amqp consume", err, bundle.active)
	}

	bundle.subClose = subCh.NotifyClose(make(chan *amqp.Error, 1))
	bundle.deliveries = deliveries

	return bundle, nil
}

func (sess *Session) supervise(
	connClose <-chan *amqp.Error,
	pubClose <-chan *amqp.Error,
	subClose <-chan *amqp.Error,
) {
	for {
		if sess.consumerCanceled.Load() {
			subClose = nil
		}

		reason, ok := sess.waitDisconnect(connClose, pubClose, subClose)
		if !ok {
			return
		}

		sess.log.Warn("amqp session disconnected", zap.String("reason", reason))

		_, clearErr := sess.resetActive(false)
		if clearErr != nil {
			sess.log.Warn("amqp clear active failed", zap.Error(clearErr))
		}

		bundle, reconnected := sess.reconnect()
		if !reconnected {
			return
		}

		connClose = bundle.connClose
		pubClose = bundle.pubClose
		subClose = bundle.subClose
	}
}

func (sess *Session) waitDisconnect(
	connClose <-chan *amqp.Error,
	pubClose <-chan *amqp.Error,
	subClose <-chan *amqp.Error,
) (string, bool) {
	select {
	case <-sess.stopCh:
		return "", false

	case amqpErr, ok := <-connClose:
		return formatCloseReason("connection", amqpErr, ok), !sess.stopped.Load()

	case amqpErr, ok := <-pubClose:
		return formatCloseReason("publisher_channel", amqpErr, ok), !sess.stopped.Load()

	case amqpErr, ok := <-subClose:
		return formatCloseReason("consumer_channel", amqpErr, ok), !sess.stopped.Load()
	}
}

func (sess *Session) reconnect() (sessionBundle, bool) {
	backoff := sess.initialBackoff

	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		if sess.stopped.Load() {
			return sessionBundle{}, false
		}

		bundle, err := sess.connect()
		if err == nil {
			if sess.applyReconnect(bundle) {
				return bundle, true
			}

			return sessionBundle{}, false
		}

		sess.log.Warn(
			"amqp reconnect failed",
			zap.Error(scrubURLError(err)),
			zap.Duration("backoff", backoff),
		)

		var ok bool

		timer, ok = waitBackoff(sess.stopCh, timer, backoff)
		if !ok {
			return sessionBundle{}, false
		}

		backoff = nextBackoff(backoff, sess.maxBackoff)
	}
}

func (sess *Session) applyReconnect(bundle sessionBundle) bool {
	sess.mu.Lock()
	if sess.stopped.Load() {
		sess.mu.Unlock()

		closeErr := bundle.active.close()
		if closeErr != nil {
			sess.log.Warn("amqp close bundle on stop", zap.Error(closeErr))
		}

		return false
	}

	sess.active.Store(bundle.active)
	canceled := sess.consumerCanceled.Load()
	sess.mu.Unlock()

	if sess.wantConsumer && !canceled && bundle.deliveries != nil {
		sess.pushDeliveries(bundle.deliveries)
	}

	sess.log.Info("amqp session reconnected")

	return true
}

func (sess *Session) pushDeliveries(deliveries <-chan amqp.Delivery) {
	select {
	case <-sess.subUpdates:
	default:
	}

	select {
	case sess.subUpdates <- deliveries:
	case <-sess.stopCh:
	}
}

func (sess *Session) forwardDeliveries(initial <-chan amqp.Delivery) {
	defer close(sess.deliveries)

	current := initial

	for {
		if current == nil {
			next, ok := sess.nextDeliveries()
			if !ok {
				return
			}

			current = next

			continue
		}

		delivery, open := <-current
		if !open {
			current = nil

			if sess.consumerCanceled.Load() || sess.stopped.Load() {
				return
			}

			continue
		}

		select {
		case sess.deliveries <- delivery:
		case <-sess.stopCh:
			return
		}
	}
}

func (sess *Session) nextDeliveries() (<-chan amqp.Delivery, bool) {
	select {
	case next, open := <-sess.subUpdates:
		return next, open

	case <-sess.cancelCh:
		return nil, false

	case <-sess.stopCh:
		return nil, false
	}
}

func (sess *Session) publish(
	ctx context.Context,
	exchange, key string,
	msg amqp.Publishing,
) (ConfirmWaiter, <-chan amqp.Return, error) {
	if sess.stopped.Load() {
		return nil, nil, ErrUnavailable
	}

	act := sess.active.Load()
	if act == nil || act.pubCh == nil || act.pubCh.IsClosed() {
		return nil, nil, ErrUnavailable
	}

	_, _ = drainReturns(act.retCh)

	waiter, err := PublishConfirmed(ctx, act.pubCh, exchange, key, msg)
	if err != nil {
		return nil, nil, scrubURLError(err)
	}

	return waiter, act.retCh, nil
}

func (sess *Session) resetActive(markStopped bool) (bool, error) {
	sess.mu.Lock()
	if markStopped {
		sess.stopped.Store(true)
	}

	wasStarted := sess.started.Load()
	prev := sess.active.Swap(nil)
	sess.mu.Unlock()

	return wasStarted, prev.close()
}

func (act *sessionActive) close() error {
	if act == nil {
		return nil
	}

	return errors.Join(closeIfOpen(act.subCh), closeIfOpen(act.pubCh), closeIfOpen(act.conn))
}

func failConnect(op string, err error, act *sessionActive) error {
	return errors.Join(fmt.Errorf("%s: %w", op, scrubURLError(err)), act.close())
}

func closeIfOpen(closer io.Closer) error {
	if closer == nil {
		return nil
	}

	err := closer.Close()
	if err != nil && !errors.Is(err, amqp.ErrClosed) {
		return scrubURLError(err)
	}

	return nil
}

func waitBackoff(stopCh <-chan struct{}, timer *time.Timer, delay time.Duration) (*time.Timer, bool) {
	if timer == nil {
		timer = time.NewTimer(delay)
	} else {
		timer.Reset(delay)
	}

	select {
	case <-stopCh:
		return timer, false

	case <-timer.C:
		return timer, true
	}
}

func nextBackoff(current, maxBackoff time.Duration) time.Duration {
	next := current * backoffFactor
	if next > maxBackoff || next <= 0 {
		return maxBackoff
	}

	return next
}

func formatCloseReason(source string, amqpErr *amqp.Error, ok bool) string {
	if !ok || amqpErr == nil {
		return source + " closed"
	}

	return source + " closed: " + strconv.Itoa(amqpErr.Code) + " " + redactUserinfo(amqpErr.Reason)
}

func scrubURLError(err error) error {
	if err == nil {
		return nil
	}

	type frame struct {
		err    error
		urlErr *url.Error
	}

	var local [2]frame
	stack := local[:0]

	var result error

	for current := err; current != nil; {
		urlErr, ok := errors.AsType[*url.Error](current)
		if !ok {
			result = redactErrorMessage(current)
			break
		}

		urlErr.URL = ""

		stack = append(stack, frame{
			err:    current,
			urlErr: urlErr,
		})

		current = urlErr.Err
	}

	for _, f := range slices.Backward(stack) {
		f.urlErr.Err = result
		result = redactErrorMessage(f.err)
	}

	return result
}

func redactErrorMessage(err error) error {
	if err == nil {
		return nil
	}

	msg := err.Error()
	redacted := redactUserinfo(msg)

	if redacted == msg {
		return err
	}

	return errors.New(redacted) //nolint:err113 // Redacted error must not unwrap raw credentials.
}

func redactUserinfo(raw string) string {
	const schemeSep = "://"

	var builder strings.Builder

	rest := raw

	for {
		sepIdx := strings.Index(rest, schemeSep)
		if sepIdx < 0 {
			if builder.Len() == 0 {
				return raw
			}

			builder.WriteString(rest)

			return builder.String()
		}

		afterScheme := sepIdx + len(schemeSep)
		authEnd := authorityEnd(rest[afterScheme:])
		authority := rest[afterScheme : afterScheme+authEnd]

		_, hostPart, found := strings.CutLast(authority, "@")
		if !found {
			builder.WriteString(rest[:afterScheme+authEnd])
			rest = rest[afterScheme+authEnd:]

			continue
		}

		builder.WriteString(rest[:afterScheme])
		builder.WriteString("[redacted]@")
		builder.WriteString(hostPart)

		rest = rest[afterScheme+authEnd:]
	}
}

func authorityEnd(segment string) int {
	for idx := range len(segment) {
		ch := segment[idx]
		if ch == '/' || ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == '"' || ch == '\'' {
			return idx
		}
	}

	return len(segment)
}
