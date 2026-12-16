package platform

import (
	"net/url"
	"strings"
	"time"

	"github.com/flexer2006/hopper/internal/domain"
)

type Config struct {
	PrefetchYAML              *int          `json:"-"                       yaml:"prefetch"`
	ReplayMaxYAML             *int          `json:"-"                       yaml:"replay_max"`
	MaxResponseBytesYAML      *int          `json:"-"                       yaml:"max_response_bytes"`
	MongoJobsCollection       string        `json:"mongo_jobs_collection"   yaml:"mongo_jobs_collection"`
	RelayIntervalYAML         string        `json:"-"                       yaml:"relay_interval"`
	HealingIntervalYAML       string        `json:"-"                       yaml:"healing_interval"`
	LeaseScanIntervalYAML     string        `json:"-"                       yaml:"lease_scan_interval"`
	HTTPAddr                  string        `json:"http_addr"               yaml:"http_addr"`
	MongoURI                  string        `json:"-"                       yaml:"mongo_uri"`
	AMQPURI                   string        `json:"-"                       yaml:"amqp_uri"`
	MongoDatabase             string        `json:"mongo_database"          yaml:"mongo_database"`
	APIToken                  string        `json:"-"                       yaml:"api_token"`
	WorkerID                  string        `json:"worker_id"               yaml:"worker_id"`
	HTTPTimeoutYAML           string        `json:"-"                       yaml:"http_timeout"`
	MongoOutcomeTimeoutYAML   string        `json:"-"                       yaml:"mongo_outcome_timeout"`
	PublishConfirmTimeoutYAML string        `json:"-"                       yaml:"publish_confirm_timeout"`
	ClaimLeaseYAML            string        `json:"-"                       yaml:"claim_lease"`
	QueueJobs                 string        `json:"queue_jobs"              yaml:"queue_jobs"`
	QueueDLQ                  string        `json:"queue_dlq"               yaml:"queue_dlq"`
	ExchangeDelay             string        `json:"exchange_delay"          yaml:"exchange_delay"`
	WorkerShutdownTimeoutYAML string        `json:"-"                       yaml:"worker_shutdown_timeout"`
	APIShutdownTimeoutYAML    string        `json:"-"                       yaml:"api_shutdown_timeout"`
	LogLevel                  string        `json:"log_level"               yaml:"log_level"`
	WorkerShutdownTimeout     time.Duration `json:"worker_shutdown_timeout" yaml:"-"`
	RelayInterval             time.Duration `json:"relay_interval"          yaml:"-"`
	APIShutdownTimeout        time.Duration `json:"api_shutdown_timeout"    yaml:"-"`
	HealingInterval           time.Duration `json:"healing_interval"        yaml:"-"`
	LeaseScanInterval         time.Duration `json:"lease_scan_interval"     yaml:"-"`
	HTTPTimeout               time.Duration `json:"http_timeout"            yaml:"-"`
	MongoOutcomeTimeout       time.Duration `json:"mongo_outcome_timeout"   yaml:"-"`
	PublishConfirmTimeout     time.Duration `json:"publish_confirm_timeout" yaml:"-"`
	ClaimLease                time.Duration `json:"claim_lease"             yaml:"-"`
	MaxRequestBytes           int           `json:"max_request_bytes"       yaml:"max_request_bytes"`
	MaxPayloadBytes           int           `json:"max_payload_bytes"       yaml:"max_payload_bytes"`
	JSONMaxDepth              int           `json:"json_max_depth"          yaml:"json_max_depth"`
	RateLimitRPM              int           `json:"rate_limit_rpm"          yaml:"rate_limit_rpm"`
	RateLimitBurst            int           `json:"rate_limit_burst"        yaml:"rate_limit_burst"`
	TrustXFFHops              int           `json:"trust_xff_hops"          yaml:"trust_xff_hops"`
	Prefetch                  int           `json:"prefetch"                yaml:"-"`
	MaxResponseBytes          int           `json:"max_response_bytes"      yaml:"-"`
	ReplayMax                 int           `json:"replay_max"              yaml:"-"`
	RetentionDays             int           `json:"retention_days"          yaml:"retention_days"`
	LogStackTraces            bool          `json:"log_stack_traces"        yaml:"log_stack_traces"`
	RetentionEnabled          bool          `json:"retention_enabled"       yaml:"retention_enabled"`
}

const (
	secretsDir                   = "/run/secrets"
	ConfigFileEnv                = "HOPPER_CONFIG_FILE"
	APITokenEnv                  = "HOPPER_API_TOKEN"
	APITokenFileEnv              = "HOPPER_API_TOKEN_FILE"
	DefaultAPITokenFile          = secretsDir + "/hopper_api_token"
	APIShutdownTimeoutEnv        = "HOPPER_API_SHUTDOWN_TIMEOUT"
	WorkerShutdownTimeoutEnv     = "HOPPER_WORKER_SHUTDOWN_TIMEOUT"
	RelayIntervalEnv             = "HOPPER_RELAY_INTERVAL"
	HealingIntervalEnv           = "HOPPER_HEALING_INTERVAL"
	LeaseScanIntervalEnv         = "HOPPER_LEASE_SCAN_INTERVAL"
	HTTPAddrEnv                  = "HOPPER_HTTP_ADDR"
	MaxRequestBytesEnv           = "HOPPER_MAX_REQUEST_BYTES"
	MaxPayloadBytesEnv           = "HOPPER_MAX_PAYLOAD_BYTES"
	JSONMaxDepthEnv              = "HOPPER_JSON_MAX_DEPTH"
	RateLimitRPMEnv              = "HOPPER_RATE_LIMIT_RPM"
	RateLimitBurstEnv            = "HOPPER_RATE_LIMIT_BURST"
	TrustXFFHopsEnv              = "HOPPER_TRUST_XFF_HOPS"
	MongoURIEnv                  = "HOPPER_MONGO_URI"
	MongoURIFileEnv              = "HOPPER_MONGO_URI_FILE"
	DefaultMongoURIFile          = secretsDir + "/hopper_mongo_uri"
	AMQPURIEnv                   = "HOPPER_AMQP_URI"
	AMQPURIFileEnv               = "HOPPER_AMQP_URI_FILE"
	DefaultAMQPURIFile           = secretsDir + "/hopper_amqp_uri"
	maxSecretFileBytes           = 4096
	MongoDatabaseEnv             = "HOPPER_MONGO_DATABASE"
	MongoJobsCollectionEnv       = "HOPPER_MONGO_JOBS_COLLECTION"
	PrefetchEnv                  = "HOPPER_PREFETCH"
	WorkerIDEnv                  = "HOPPER_WORKER_ID"
	HTTPTimeoutEnv               = "HOPPER_HTTP_TIMEOUT"
	MaxResponseBytesEnv          = "HOPPER_MAX_RESPONSE_BYTES"
	MongoOutcomeTimeoutEnv       = "HOPPER_MONGO_OUTCOME_TIMEOUT"
	PublishConfirmTimeoutEnv     = "HOPPER_PUBLISH_CONFIRM_TIMEOUT"
	ClaimLeaseEnv                = "HOPPER_CLAIM_LEASE"
	QueueJobsEnv                 = "HOPPER_QUEUE_JOBS"
	QueueDLQEnv                  = "HOPPER_QUEUE_DLQ"
	ExchangeDelayEnv             = "HOPPER_EXCHANGE_DELAY"
	RetentionEnabledEnv          = "HOPPER_RETENTION_ENABLED"
	RetentionDaysEnv             = "HOPPER_RETENTION_DAYS"
	ReplayMaxEnv                 = "HOPPER_REPLAY_MAX"
	MinAPITokenBytes             = 32
	DefaultAPIShutdownTimeout    = 10 * time.Second
	DefaultWorkerShutdownTimeout = 30 * time.Second
	DefaultRelayInterval         = 2 * time.Second
	DefaultHealingInterval       = 30 * time.Second
	DefaultLeaseScanInterval     = 5 * time.Second
	DefaultHTTPTimeout           = 10 * time.Second
	DefaultMongoOutcomeTimeout   = 5 * time.Second
	DefaultPublishConfirmTimeout = 5 * time.Second
	DefaultClaimLease            = 30 * time.Second
	DefaultHTTPAddr              = ":9999"
	DefaultMaxRequestBytes       = 524288
	DefaultMaxPayloadBytes       = 262144
	DefaultMaxResponseBytes      = 1048576
	DefaultJSONMaxDepth          = 64
	DefaultRateLimitRPM          = 100
	DefaultRateLimitBurst        = 20
	DefaultReplayMax             = 20
	invalidURLPlaceholder        = "[INVALID_URL]"
)

func (cfg *Config) AttemptBudget() time.Duration {
	return cfg.HTTPTimeout + cfg.MongoOutcomeTimeout + cfg.PublishConfirmTimeout + domain.LeaseMargin
}

func (cfg *Config) FillRuntimeDefaults() {
	if cfg == nil {
		return
	}

	if cfg.HTTPTimeout == 0 {
		cfg.HTTPTimeout = DefaultHTTPTimeout
	}

	if cfg.MongoOutcomeTimeout == 0 {
		cfg.MongoOutcomeTimeout = DefaultMongoOutcomeTimeout
	}

	if cfg.PublishConfirmTimeout == 0 {
		cfg.PublishConfirmTimeout = DefaultPublishConfirmTimeout
	}

	if cfg.ClaimLease == 0 {
		cfg.ClaimLease = DefaultClaimLease
	}

	if cfg.MaxResponseBytes == 0 {
		cfg.MaxResponseBytes = DefaultMaxResponseBytes
	}

	if cfg.ReplayMax == 0 {
		cfg.ReplayMax = DefaultReplayMax
	}

	if cfg.QueueJobs == "" {
		cfg.QueueJobs = domain.QueueJobs
	}

	if cfg.QueueDLQ == "" {
		cfg.QueueDLQ = domain.QueueDLQ
	}
}

func (cfg *Config) SanitizedMongoURI() string {
	if cfg == nil {
		return ""
	}

	return sanitizeURL(cfg.MongoURI)
}

func (cfg *Config) SanitizedAMQPURI() string {
	if cfg == nil {
		return ""
	}

	return sanitizeURL(cfg.AMQPURI)
}

func APIStopTimeout(cfg *Config) time.Duration { return cfg.APIShutdownTimeout }

func WorkerStopTimeout(cfg *Config) time.Duration { return cfg.WorkerShutdownTimeout }

func sanitizeURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}

	parsed, err := url.Parse(trimmed)
	if err != nil {
		return invalidURLPlaceholder
	}

	return parsed.Redacted()
}
