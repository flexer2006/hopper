package fworker

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/fxx"
	"github.com/flexer2006/hopper/internal/persist"
	"github.com/flexer2006/hopper/internal/platform"
	"github.com/flexer2006/hopper/internal/worker"
)

type amqpSource struct{ session *broker.Session }

type amqpDelivery struct{ delivery amqp.Delivery }

const (
	healthSocketName   = "hopper-worker-health.sock"
	healthProbeTimeout = 5 * time.Second
	healthOKReply      = "ok"
)

var (
	errDeliveriesClosed = errors.New("amqp source: deliveries closed")
	errHealthProbe      = errors.New("worker health check failed")
)

func (s *amqpSource) Next(ctx context.Context) (worker.Delivery, error) {
	if s == nil || s.session == nil {
		return nil, fmt.Errorf("amqp source: %w", broker.ErrUnavailable)
	}

	deliveries := s.session.Deliveries()
	if deliveries == nil {
		return nil, fmt.Errorf("amqp source: %w", broker.ErrUnavailable)
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()

	case delivery, ok := <-deliveries:
		if !ok {
			return nil, errDeliveriesClosed
		}

		return &amqpDelivery{delivery: delivery}, nil
	}
}

func (s *amqpSource) CancelConsumer() error {
	if s == nil || s.session == nil {
		return nil
	}

	return s.session.CancelConsumer("")
}

func (d *amqpDelivery) Body() []byte { return d.delivery.Body }

func (d *amqpDelivery) Ack() error { return broker.Ack(&d.delivery) }

func (d *amqpDelivery) Nack(requeue bool) error {
	if requeue {
		return broker.NackRequeue(&d.delivery)
	}

	return broker.NackDrop(&d.delivery)
}

func Production() fx.Option {
	return fx.Options(
		fx.Decorate(fxx.ValidateInfrastructure),
		fx.Provide(fxx.OpenStore),
		fx.Provide(openBroker),
		bindPorts(),
		fx.Invoke(startHealthProbe),
	)
}

func CheckHealth(ctx context.Context) error {
	return CheckHealthSocket(ctx, healthSocketPath())
}

func CheckHealthSocket(ctx context.Context, sockPath string) error {
	probeCtx, cancel := context.WithTimeout(ctx, healthProbeTimeout)
	defer cancel()

	var dialer net.Dialer

	conn, err := dialer.DialContext(probeCtx, "unix", sockPath)
	if err != nil {
		return fmt.Errorf("dial worker health: %w", err)
	}

	defer func() {
		_ = conn.Close()
	}()

	err = conn.SetDeadline(time.Now().Add(healthProbeTimeout))
	if err != nil {
		return fmt.Errorf("set worker health deadline: %w", err)
	}

	line, readErr := bufio.NewReader(conn).ReadString('\n')
	if readErr != nil {
		return fmt.Errorf("read worker health: %w", readErr)
	}

	reply := strings.TrimSpace(line)
	if reply != healthOKReply {
		return fmt.Errorf("%w: %s", errHealthProbe, reply)
	}

	return nil
}

func bindPorts() fx.Option {
	return fx.Options(
		fx.Provide(func(store *persist.Store) deliver.Jobs { return store }),
		fx.Provide(func(store *persist.Store) dispatch.Jobs { return store }),
		fx.Provide(func(sess *broker.Session) *broker.Publisher { return sess.Publisher() }),
		fx.Provide(func(sess *broker.Session) dispatch.Publisher { return sess.Publisher() }),
		fx.Provide(func(sess *broker.Session) worker.Source {
			return &amqpSource{session: sess}
		}),
	)
}

func openBroker(lc fx.Lifecycle, cfg *platform.Config, log *zap.Logger) *broker.Session {
	return fxx.OpenBrokerSession(lc, cfg, log, fxx.BrokerOptions{
		Consume:     true,
		ConsumerTag: "hopper-" + workerID(cfg.WorkerID),
	})
}

func healthSocketPath() string {
	return filepath.Join(os.TempDir(), healthSocketName)
}

func startHealthProbe(lc fx.Lifecycle, store *persist.Store, sess *broker.Session, log *zap.Logger) {
	bindHealthProbe(lc, healthSocketPath(), store, sess, log)
}

func bindHealthProbe(
	lc fx.Lifecycle,
	sockPath string,
	store *persist.Store,
	sess *broker.Session,
	log *zap.Logger,
) {
	var (
		ln        net.Listener
		stopServe func(context.Context) error
	)

	lc.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			rmErr := os.Remove(sockPath)
			if rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return fmt.Errorf("remove stale health socket: %w", rmErr)
			}

			var listenCfg net.ListenConfig

			opened, err := listenCfg.Listen(ctx, "unix", sockPath)
			if err != nil {
				return fmt.Errorf("listen worker health: %w", err)
			}

			ln = opened
			stopServe = startProbeLoop(ctx, opened, store, sess, log)

			return nil
		},
		OnStop: func(ctx context.Context) error {
			var errs []error

			if ln != nil {
				active := ln
				ln = nil

				closeErr := active.Close()
				if closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
					errs = append(errs, closeErr)
				}
			}

			rmErr := os.Remove(sockPath)
			if rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				errs = append(errs, rmErr)
			}

			if stopServe != nil {
				stopFn := stopServe
				stopServe = nil

				errs = append(errs, stopFn(ctx))
			}

			return errors.Join(errs...)
		},
	})
}

func startProbeLoop(
	parent context.Context,
	ln net.Listener,
	store *persist.Store,
	sess *broker.Session,
	log *zap.Logger,
) func(context.Context) error {
	serveCtx, cancel := context.WithCancel(context.WithoutCancel(parent))

	var wg sync.WaitGroup

	wg.Go(func() {
		serveHealthProbe(serveCtx, ln, store, sess, log)
	})

	return func(stopCtx context.Context) error {
		cancel()

		return fxx.WaitDone(stopCtx, &wg)
	}
}

func serveHealthProbe(
	ctx context.Context,
	ln net.Listener,
	store *persist.Store,
	sess *broker.Session,
	log *zap.Logger,
) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			if !errors.Is(err, net.ErrClosed) && log != nil {
				log.Warn("worker health accept", zap.Error(err))
			}

			return
		}

		handleHealthConn(ctx, conn, store, sess, log)
	}
}

func handleHealthConn(
	parent context.Context,
	conn net.Conn,
	store *persist.Store,
	sess *broker.Session,
	log *zap.Logger,
) {
	defer func() {
		_ = conn.Close()
	}()

	err := conn.SetDeadline(time.Now().Add(healthProbeTimeout))
	if err != nil {
		return
	}

	ctx, cancel := context.WithTimeout(parent, healthProbeTimeout)
	defer cancel()

	reply := healthOKReply

	depErr := checkDependencies(ctx, store, sess)
	if depErr != nil {
		reply = "unhealthy: " + depErr.Error()
	}

	_, writeErr := conn.Write([]byte(reply + "\n"))
	if writeErr != nil && log != nil {
		log.Debug("worker health write", zap.Error(writeErr))
	}
}

func checkDependencies(ctx context.Context, store *persist.Store, sess *broker.Session) error {
	return errors.Join(
		fxx.CheckMongo(ctx, store),
		fxx.CheckAMQP(sess),
	)
}
