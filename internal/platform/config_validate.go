package platform

import (
	"fmt"

	"github.com/flexer2006/hopper/internal/domain"
)

func (cfg *Config) ValidateInfrastructure() error {
	if cfg.MongoURI == "" || cfg.AMQPURI == "" {
		return fmt.Errorf("%w: mongo_uri and amqp_uri are required for production", ErrConfig)
	}

	return nil
}

func (cfg *Config) validate() error {
	err := cfg.validateLimits()
	if err != nil {
		return err
	}

	err = cfg.validateTopology()
	if err != nil {
		return err
	}

	if cfg.ClaimLease < cfg.AttemptBudget() {
		return fmt.Errorf("%w: claim_lease %s below FR-46 budget %s", ErrConfig, cfg.ClaimLease, cfg.AttemptBudget())
	}

	return nil
}

func (cfg *Config) validateLimits() error {
	if len(cfg.APIToken) < MinAPITokenBytes {
		return ErrAPIToken
	}

	if cfg.JSONMaxDepth < 1 {
		return fmt.Errorf("%w: json_max_depth must be >= 1", ErrConfig)
	}

	if cfg.MaxRequestBytes < 1 || cfg.MaxPayloadBytes < 1 || cfg.MaxResponseBytes < 1 {
		return fmt.Errorf("%w: byte caps must be >= 1", ErrConfig)
	}

	if cfg.RateLimitRPM < 1 || cfg.RateLimitBurst < 1 {
		return fmt.Errorf("%w: rate limit must be >= 1", ErrConfig)
	}

	if cfg.Prefetch < 1 {
		return fmt.Errorf("%w: prefetch must be >= 1", ErrConfig)
	}

	if cfg.ReplayMax != DefaultReplayMax {
		return fmt.Errorf(
			"%w: replay_max must be %d until persist history cap is configurable",
			ErrConfig,
			DefaultReplayMax,
		)
	}

	if cfg.RetentionEnabled || cfg.RetentionDays != 0 {
		return fmt.Errorf(
			"%w: retention is not implemented (keep retention_enabled false and retention_days 0)",
			ErrConfig,
		)
	}

	return nil
}

func (cfg *Config) validateTopology() error {
	if (cfg.MongoURI == "") != (cfg.AMQPURI == "") {
		return fmt.Errorf("%w: mongo_uri and amqp_uri must be configured together", ErrConfig)
	}

	if cfg.MongoDatabase == "" || cfg.MongoJobsCollection == "" {
		return fmt.Errorf("%w: mongo database and collection must be set", ErrConfig)
	}

	if cfg.QueueJobs != domain.QueueJobs || cfg.QueueDLQ != domain.QueueDLQ {
		return fmt.Errorf(
			"%w: queue_jobs and queue_dlq must match topology %s/%s",
			ErrConfig,
			domain.QueueJobs,
			domain.QueueDLQ,
		)
	}

	return nil
}
