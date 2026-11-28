package fxx

import (
	"context"
	"fmt"
	"math"

	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/persist"
	"github.com/flexer2006/hopper/internal/platform"
)

func RequireInfrastructure(cfg *platform.Config) error {
	if cfg == nil {
		return fmt.Errorf("%w: missing config", platform.ErrConfig)
	}

	resolved := *cfg
	resolved.FillRuntimeDefaults()

	err := resolved.ValidateInfrastructure()
	if err != nil {
		return err
	}

	if !persist.URIHasReplicaSet(resolved.MongoURI) {
		return fmt.Errorf("mongo_uri: %w", persist.ErrStandalone)
	}

	err = broker.ValidateURI(resolved.AMQPURI)
	if err != nil {
		return fmt.Errorf("amqp_uri: %w", err)
	}

	if resolved.ExchangeDelay != "" && resolved.ExchangeDelay != broker.ExchangeDelayDLX {
		return fmt.Errorf("exchange_delay must be %s: %w", broker.ExchangeDelayDLX, platform.ErrConfig)
	}

	err = persist.CheckLeaseBudget(
		resolved.ClaimLease,
		resolved.HTTPTimeout,
		resolved.MongoOutcomeTimeout,
		resolved.PublishConfirmTimeout,
	)
	if err != nil {
		return fmt.Errorf("lease budget: %w", err)
	}

	return nil
}

func ValidateInfrastructure(cfg *platform.Config) (*platform.Config, error) {
	err := RequireInfrastructure(cfg)
	if err != nil {
		return nil, err
	}

	return cfg, nil
}

func BindRuntime(lc fx.Lifecycle, cfg *platform.Config, log *zap.Logger) {
	lc.Append(fx.StartStopHook(
		func(_ context.Context) error {
			calibrated, err := platform.CalibrateMemoryLimit()
			if err != nil && log != nil {
				log.Warn("cgroup memory limit calibration skipped", zap.Error(err))
			} else if calibrated > 0 && calibrated < math.MaxInt64 && log != nil {
				log.Info("calibrated runtime memory limit from cgroup", zap.Int64("limit_bytes", calibrated))
			}

			if log != nil && cfg != nil {
				log.Info(
					"runtime infrastructure endpoints",
					zap.String("mongo_endpoint", cfg.SanitizedMongoURI()),
					zap.String("amqp_endpoint", cfg.SanitizedAMQPURI()),
				)
			}

			return nil
		},
		func(_ context.Context) error {
			platform.SyncLogger(log)

			return nil
		},
	))
}
