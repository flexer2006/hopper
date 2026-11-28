package fxx_test

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.uber.org/fx"
	"go.uber.org/goleak"
	"go.uber.org/zap/zapcore"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/fxx"
	"github.com/flexer2006/hopper/internal/persist"
	"github.com/flexer2006/hopper/internal/platform"
)

const (
	replicaMongoURI    = "mongodb://mongo:27017/?replicaSet=rs0"
	standaloneMongoURI = "mongodb://mongo:27017"
	validAMQPURI       = "amqp://rabbitmq:5672/"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestRequireInfrastructure(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		want error
		cfg  *platform.Config
		name string
	}{
		{
			name: "nil config",
			cfg:  nil,
			want: platform.ErrConfig,
		},
		{
			name: "missing",
			cfg:  new(platform.Config),
			want: platform.ErrConfig,
		},
		{
			name: "standalone",
			cfg:  &platform.Config{MongoURI: standaloneMongoURI, AMQPURI: validAMQPURI},
			want: persist.ErrStandalone,
		},
		{
			name: "bad amqp",
			cfg:  &platform.Config{MongoURI: replicaMongoURI, AMQPURI: "http://rabbitmq/"},
			want: broker.ErrURI,
		},
		{
			name: "bad exchange delay",
			cfg: &platform.Config{
				MongoURI:      replicaMongoURI,
				AMQPURI:       validAMQPURI,
				ExchangeDelay: "custom.dlx",
			},
			want: platform.ErrConfig,
		},
		{
			name: "lease budget exceeded",
			cfg: &platform.Config{
				MongoURI:    replicaMongoURI,
				AMQPURI:     validAMQPURI,
				ClaimLease:  time.Second,
				HTTPTimeout: 10 * time.Second,
			},
			want: persist.ErrLeaseBudget,
		},
		{
			name: "ok",
			cfg:  &platform.Config{MongoURI: replicaMongoURI, AMQPURI: validAMQPURI},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := fxx.RequireInfrastructure(tc.cfg)
			if tc.want == nil {
				if err != nil {
					t.Fatalf("RequireInfrastructure() err = %v", err)
				}

				return
			}

			if !errors.Is(err, tc.want) {
				t.Fatalf("RequireInfrastructure() err = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestValidateInfrastructureRunsBeforeModuleInvokes(t *testing.T) {
	t.Parallel()

	invoked := false

	app := fx.New(
		fx.NopLogger,
		fx.Supply(&platform.Config{
			MongoURI: standaloneMongoURI,
			AMQPURI:  validAMQPURI,
		}),
		fx.Module("child",
			fx.Invoke(func(_ *platform.Config) {
				invoked = true
			}),
		),
		fx.Decorate(fxx.ValidateInfrastructure),
	)

	if !errors.Is(app.Err(), persist.ErrStandalone) {
		t.Fatalf("app.Err() = %v, want ErrStandalone", app.Err())
	}

	if invoked {
		t.Fatal("child module invoke ran before ValidateInfrastructure rejected config")
	}
}

func TestBindRuntimeLogsSanitizedEndpoints(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer

	const (
		mongoInput = "alpha-example-value"
		amqpInput  = "beta-example-value"
	)

	cfg := &platform.Config{
		LogLevel: "info",
		MongoURI: fmt.Sprintf("mongodb://hopper:%s@mongo:27017/hopper?replicaSet=rs0", mongoInput),
		AMQPURI:  fmt.Sprintf("amqp://hopper:%s@rabbitmq:5672/", amqpInput),
	}

	log, err := platform.NewLoggerWithWriter(cfg, zapcore.AddSync(&buf))
	if err != nil {
		t.Fatalf("NewLoggerWithWriter() err = %v", err)
	}

	app := fx.New(
		fx.NopLogger,
		fx.Supply(cfg, log),
		fx.Invoke(fxx.BindRuntime),
	)
	if err := app.Err(); err != nil {
		t.Fatalf("app.Err() = %v", err)
	}

	if err := app.Start(t.Context()); err != nil {
		t.Fatalf("app.Start() = %v", err)
	}

	if err := app.Stop(t.Context()); err != nil {
		t.Fatalf("app.Stop() = %v", err)
	}

	wantMongo := fmt.Sprintf("mongodb://hopper:%s@mongo:27017/hopper?replicaSet=rs0", "xxxxx")
	wantAMQP := fmt.Sprintf("amqp://hopper:%s@rabbitmq:5672/", "xxxxx")

	logged := buf.String()
	if !strings.Contains(logged, wantMongo) {
		t.Fatalf("startup log missing sanitized mongo_endpoint: %s", logged)
	}

	if !strings.Contains(logged, wantAMQP) {
		t.Fatalf("startup log missing sanitized amqp_endpoint: %s", logged)
	}

	if strings.Contains(logged, mongoInput) || strings.Contains(logged, amqpInput) {
		t.Fatalf("startup log leaked raw credential: %s", logged)
	}
}
