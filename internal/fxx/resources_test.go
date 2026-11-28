package fxx_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/fxx"
	"github.com/flexer2006/hopper/internal/persist"
	"github.com/flexer2006/hopper/internal/platform"
)

func TestMongoOptions(t *testing.T) {
	t.Parallel()

	cfg := &platform.Config{
		MongoURI:            replicaMongoURI,
		MongoDatabase:       "hopper",
		MongoJobsCollection: "jobs",
		LeaseScanInterval:   5 * time.Second,
	}

	opts := fxx.MongoOptions(cfg)
	if opts.Lease != platform.DefaultClaimLease {
		t.Fatalf("Lease = %s, want %s", opts.Lease, platform.DefaultClaimLease)
	}

	if opts.URI != replicaMongoURI || opts.Database != "hopper" || opts.Collection != "jobs" {
		t.Fatalf("MongoOptions() = %+v", opts)
	}

	cfg.ClaimLease = 45 * time.Second
	if got := fxx.MongoOptions(cfg).Lease; got != 45*time.Second {
		t.Fatalf("explicit Lease = %s, want 45s", got)
	}
}

func TestHealthCheckHelpers(t *testing.T) {
	t.Parallel()

	if err := fxx.CheckMongo(t.Context(), nil); !errors.Is(err, persist.ErrNotOpen) {
		t.Fatalf("CheckMongo(nil) = %v, want ErrNotOpen", err)
	}

	if err := fxx.CheckMongo(t.Context(), new(persist.Store)); !errors.Is(err, persist.ErrNotOpen) {
		t.Fatalf("CheckMongo(unopened) = %v, want ErrNotOpen", err)
	}

	if err := fxx.CheckAMQP(nil); !errors.Is(err, broker.ErrUnavailable) {
		t.Fatalf("CheckAMQP(nil) = %v, want ErrUnavailable", err)
	}

	sess := broker.NewSession(broker.SessionConfig{URI: validAMQPURI})
	if err := fxx.CheckAMQP(sess); !errors.Is(err, broker.ErrUnavailable) {
		t.Fatalf("CheckAMQP(unstarted) = %v, want ErrUnavailable", err)
	}
}

func TestFilterAMQPClosed(t *testing.T) {
	t.Parallel()

	if err := fxx.FilterAMQPClosed(nil); err != nil {
		t.Fatalf("FilterAMQPClosed(nil) = %v", err)
	}

	if err := fxx.FilterAMQPClosed(amqp.ErrClosed); err != nil {
		t.Fatalf("FilterAMQPClosed(ErrClosed) = %v, want nil", err)
	}

	other := errors.New("boom")
	if err := fxx.FilterAMQPClosed(other); !errors.Is(err, other) {
		t.Fatalf("FilterAMQPClosed(other) = %v, want %v", err, other)
	}

	joinedDeadline := errors.Join(amqp.ErrClosed, context.DeadlineExceeded)
	if err := fxx.FilterAMQPClosed(joinedDeadline); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("FilterAMQPClosed(deadline) = %v, want DeadlineExceeded", err)
	}
}

func TestWaitDone(t *testing.T) {
	t.Parallel()

	release := make(chan struct{})

	var wg sync.WaitGroup
	wg.Go(func() {
		<-release
	})

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()

	if err := fxx.WaitDone(ctx, &wg); !errors.Is(err, context.DeadlineExceeded) {
		close(release)
		wg.Wait()
		t.Fatalf("WaitDone(timeout) = %v, want DeadlineExceeded", err)
	}

	close(release)

	if err := fxx.WaitDone(t.Context(), &wg); err != nil {
		t.Fatalf("WaitDone(done) = %v, want nil", err)
	}
}

func TestOpenStoreAndBrokerSessionProvide(t *testing.T) {
	t.Parallel()

	cfg := &platform.Config{
		MongoURI: replicaMongoURI,
		AMQPURI:  validAMQPURI,
	}
	cfg.FillRuntimeDefaults()

	var (
		store *persist.Store
		sess  *broker.Session
	)

	app := fx.New(
		fx.NopLogger,
		fx.Supply(cfg, zap.NewNop()),
		fx.Provide(fxx.OpenStore),
		fx.Provide(func(lc fx.Lifecycle, c *platform.Config, log *zap.Logger) *broker.Session {
			return fxx.OpenBrokerSession(lc, c, log, fxx.BrokerOptions{
				Consume:     true,
				ConsumerTag: "hopper-test",
			})
		}),
		fx.Populate(&store, &sess),
	)
	if err := app.Err(); err != nil {
		t.Fatalf("app.Err() = %v", err)
	}

	if store == nil || sess == nil || sess.Deliveries() == nil {
		t.Fatalf("store=%v sess=%v", store, sess)
	}
}
