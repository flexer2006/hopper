package broker

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strings"
	"sync"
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
	conn                                      sessionConn
	subCh, pubCh                              sessionChannel
	pub                                       *Publisher
	stopCh                                    chan struct{}
	dial                                      func(uri string) (sessionConn, error)
	log                                       *zap.Logger
	retCh                                     <-chan amqp.Return
	cancelCh                                  chan struct{}
	deliveries                                chan amqp.Delivery
	subUpdates                                chan (<-chan amqp.Delivery)
	consumerTag, consumerQueue                string
	cfg                                       SessionConfig
	wg                                        sync.WaitGroup
	initialBackoff                            time.Duration
	prefetch                                  int
	maxBackoff                                time.Duration
	mu                                        sync.RWMutex
	stopOnce, cancelOnce, closeDeliveriesOnce sync.Once
	wantConsumer                              bool
	starting, started, stopped                bool
	consumerCanceled                          bool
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

type sessionBundle struct {
	conn               sessionConn
	pubCh, subCh       sessionChannel
	retCh              <-chan amqp.Return
	connClose          <-chan *amqp.Error
	pubClose, subClose <-chan *amqp.Error
	deliveries         <-chan amqp.Delivery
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
	cfg.Log = cmp.Or(cfg.Log, zap.NewNop())

	if cfg.Consume || cfg.ConsumerQueue != "" {
		cfg.Consume = true
		cfg.ConsumerQueue = cmp.Or(cfg.ConsumerQueue, QueueJobs)
		cfg.ConsumerTag = cmp.Or(cfg.ConsumerTag, defaultConsumerTag)
		cfg.Prefetch = cmp.Or(cfg.Prefetch, PrefetchCount)
	}

	sess := new(Session{
		cfg:            cfg,
		dial:           dialConn,
		log:            cfg.Log,
		initialBackoff: cfg.InitialBackoff,
		maxBackoff:     cfg.MaxBackoff,
		consumerQueue:  cfg.ConsumerQueue,
		consumerTag:    cfg.ConsumerTag,
		prefetch:       cfg.Prefetch,
		wantConsumer:   cfg.Consume,
		subUpdates:     make(chan (<-chan amqp.Delivery), 1),
		stopCh:         make(chan struct{}),
		cancelCh:       make(chan struct{}),
	})

	if cfg.Consume {
		sess.deliveries = make(chan amqp.Delivery)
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

	err = ctx.Err()
	if err != nil {
		sess.abortStart()

		return err
	}

	err = ValidateURI(sess.cfg.URI)
	if err != nil {
		sess.abortStart()

		return err
	}

	bundle, err := sess.connect()
	if err != nil {
		sess.abortStart()

		return err
	}

	err = ctx.Err()
	if err != nil {
		sess.abortStart()

		return errors.Join(err, closeBundle(bundle))
	}

	return sess.commitStart(bundle)
}

func (sess *Session) Stop(ctx context.Context) error {
	if sess == nil {
		return nil
	}

	sess.stopOnce.Do(func() { close(sess.stopCh) })
	sess.cancelOnce.Do(func() { close(sess.cancelCh) })

	closeErr := sess.closeActive()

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
	if sess == nil {
		return false
	}

	sess.mu.RLock()
	defer sess.mu.RUnlock()

	if !sess.started || sess.stopped {
		return false
	}

	if sess.conn == nil || sess.conn.IsClosed() || sess.pubCh == nil || sess.pubCh.IsClosed() {
		return false
	}

	if sess.wantConsumer && !sess.consumerCanceled {
		return sess.subCh != nil && !sess.subCh.IsClosed()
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
	sess.consumerCanceled = true
	sess.cancelOnce.Do(func() { close(sess.cancelCh) })
	subCh := sess.subCh
	activeTag := sess.consumerTag
	sess.mu.Unlock()

	if tag == "" {
		tag = activeTag
	}

	if subCh == nil {
		return nil
	}

	err := subCh.Cancel(tag, false)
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

	if sess.stopped {
		return ErrUnavailable
	}

	if sess.started || sess.starting {
		return ErrAlreadyStarted
	}

	sess.starting = true

	return nil
}

func (sess *Session) abortStart() {
	sess.mu.Lock()
	sess.starting = false
	sess.mu.Unlock()
}

func (sess *Session) commitStart(bundle *sessionBundle) error {
	sess.mu.Lock()
	if sess.stopped {
		sess.starting = false
		sess.mu.Unlock()

		return errors.Join(ErrUnavailable, closeBundle(bundle))
	}

	sess.setBundleLocked(bundle)
	sess.starting = false
	sess.started = true
	sess.mu.Unlock()

	sess.wg.Go(func() {
		sess.supervise(bundle.connClose, bundle.pubClose, bundle.subClose)
	})

	if sess.wantConsumer {
		sess.wg.Go(func() {
			sess.forwardDeliveries(bundle.deliveries)
		})
	}

	return nil
}

func (sess *Session) setBundleLocked(bundle *sessionBundle) {
	sess.conn = bundle.conn
	sess.pubCh = bundle.pubCh
	sess.subCh = bundle.subCh
	sess.retCh = bundle.retCh
}

func (sess *Session) connect() (*sessionBundle, error) {
	conn, err := sess.dial(sess.cfg.URI)
	if err != nil {
		return nil, scrubURLError(err)
	}

	pubCh, err := conn.Channel()
	if err != nil {
		return nil, errors.Join(
			fmt.Errorf("amqp publisher channel: %w", scrubURLError(err)),
			closeIfOpen(conn),
		)
	}

	err = PreparePublisher(pubCh)
	if err != nil {
		return nil, errors.Join(
			fmt.Errorf("amqp prepare publisher: %w", scrubURLError(err)),
			closeIfOpen(pubCh),
			closeIfOpen(conn),
		)
	}

	bundle := new(sessionBundle)
	bundle.conn = conn
	bundle.pubCh = pubCh
	bundle.retCh = pubCh.NotifyReturn(make(chan amqp.Return, returnBufferSize))
	bundle.connClose = conn.NotifyClose(make(chan *amqp.Error, 1))
	bundle.pubClose = pubCh.NotifyClose(make(chan *amqp.Error, 1))

	if !sess.wantConsumer || sess.canceled() {
		return bundle, nil
	}

	return sess.prepareConsumer(bundle)
}

func (sess *Session) prepareConsumer(bundle *sessionBundle) (*sessionBundle, error) {
	subCh, err := bundle.conn.Channel()
	if err != nil {
		return nil, errors.Join(
			fmt.Errorf("amqp consumer channel: %w", scrubURLError(err)),
			closeBundle(bundle),
		)
	}

	err = SetPrefetch(subCh, sess.prefetch)
	if err != nil {
		return nil, errors.Join(
			fmt.Errorf("amqp consumer qos: %w", scrubURLError(err)),
			closeIfOpen(subCh),
			closeBundle(bundle),
		)
	}

	deliveries, err := subCh.Consume(sess.consumerQueue, sess.consumerTag, false, false, false, false, nil)
	if err != nil {
		return nil, errors.Join(
			fmt.Errorf("amqp consume: %w", scrubURLError(err)),
			closeIfOpen(subCh),
			closeBundle(bundle),
		)
	}

	bundle.subCh = subCh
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
		if sess.canceled() {
			subClose = nil
		}

		reason, ok := sess.waitDisconnect(connClose, pubClose, subClose)
		if !ok {
			return
		}

		sess.log.Warn("amqp session disconnected", zap.String("reason", reason))

		clearErr := sess.clearActive()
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
		return formatCloseReason("connection", amqpErr, ok), !sess.stopping()

	case amqpErr, ok := <-pubClose:
		return formatCloseReason("publisher_channel", amqpErr, ok), !sess.stopping()

	case amqpErr, ok := <-subClose:
		return formatCloseReason("consumer_channel", amqpErr, ok), !sess.stopping()
	}
}

func (sess *Session) reconnect() (*sessionBundle, bool) {
	backoff := sess.initialBackoff

	for {
		if sess.stopping() {
			return nil, false
		}

		bundle, err := sess.connect()
		if err == nil {
			if sess.applyReconnect(bundle) {
				return bundle, true
			}

			return nil, false
		}

		sess.log.Warn(
			"amqp reconnect failed",
			zap.Error(scrubURLError(err)),
			zap.Duration("backoff", backoff),
		)

		if !waitBackoff(sess.stopCh, backoff) {
			return nil, false
		}

		backoff = nextBackoff(backoff, sess.maxBackoff)
	}
}

func (sess *Session) applyReconnect(bundle *sessionBundle) bool {
	sess.mu.Lock()
	if sess.stopped {
		sess.mu.Unlock()

		closeErr := closeBundle(bundle)
		if closeErr != nil {
			sess.log.Warn("amqp close bundle on stop", zap.Error(closeErr))
		}

		return false
	}

	sess.setBundleLocked(bundle)
	canceled := sess.consumerCanceled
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
	defer sess.closeDeliveries()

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

			if sess.canceled() || sess.stopping() {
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

func (sess *Session) closeDeliveries() {
	sess.closeDeliveriesOnce.Do(func() {
		if sess.deliveries != nil {
			close(sess.deliveries)
		}
	})
}

func (sess *Session) publish(
	ctx context.Context,
	exchange, key string,
	msg amqp.Publishing,
) (ConfirmWaiter, <-chan amqp.Return, error) {
	sess.mu.RLock()
	stopped := sess.stopped
	pubCh := sess.pubCh
	retCh := sess.retCh
	sess.mu.RUnlock()

	if stopped || pubCh == nil || pubCh.IsClosed() {
		return nil, nil, ErrUnavailable
	}

	_, _ = drainReturns(retCh)

	waiter, err := PublishConfirmed(ctx, pubCh, exchange, key, msg)
	if err != nil {
		return nil, nil, scrubURLError(err)
	}

	return waiter, retCh, nil
}

func (sess *Session) clearActive() error {
	sess.mu.Lock()
	conn := sess.conn
	pubCh := sess.pubCh
	subCh := sess.subCh
	sess.conn = nil
	sess.pubCh = nil
	sess.subCh = nil
	sess.retCh = nil
	sess.mu.Unlock()

	return closeResources(subCh, pubCh, conn)
}

func (sess *Session) closeActive() error {
	sess.mu.Lock()
	sess.stopped = true
	conn := sess.conn
	pubCh := sess.pubCh
	subCh := sess.subCh
	sess.conn = nil
	sess.pubCh = nil
	sess.subCh = nil
	sess.retCh = nil
	sess.mu.Unlock()

	return closeResources(subCh, pubCh, conn)
}

func (sess *Session) stopping() bool {
	select {
	case <-sess.stopCh:
		return true

	default:
		return false
	}
}

func (sess *Session) canceled() bool {
	sess.mu.RLock()
	defer sess.mu.RUnlock()

	return sess.consumerCanceled
}

func closeBundle(bundle *sessionBundle) error {
	if bundle == nil {
		return nil
	}

	return closeResources(bundle.subCh, bundle.pubCh, bundle.conn)
}

func closeResources(subCh, pubCh sessionChannel, conn sessionConn) error {
	var errs []error

	if subCh != nil {
		errs = append(errs, closeIfOpen(subCh))
	}

	if pubCh != nil {
		errs = append(errs, closeIfOpen(pubCh))
	}

	if conn != nil {
		errs = append(errs, closeIfOpen(conn))
	}

	return errors.Join(errs...)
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

func waitBackoff(stopCh <-chan struct{}, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-stopCh:
		return false

	case <-timer.C:
		return true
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

	return fmt.Sprintf("%s closed: %d %s", source, amqpErr.Code, redactUserinfo(amqpErr.Reason))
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
		authorityEnd := authorityEnd(rest[afterScheme:])
		authority := rest[afterScheme : afterScheme+authorityEnd]

		_, hostPart, found := strings.CutLast(authority, "@")
		if !found {
			builder.WriteString(rest[:afterScheme+authorityEnd])
			rest = rest[afterScheme+authorityEnd:]

			continue
		}

		builder.WriteString(rest[:afterScheme])
		builder.WriteString("[redacted]@")
		builder.WriteString(hostPart)

		rest = rest[afterScheme+authorityEnd:]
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
