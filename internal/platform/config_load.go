package platform

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.uber.org/config"

	"github.com/flexer2006/hopper/internal/domain"
)

type envBinding[T any] struct {
	target   *T
	fallback T
	env      string
}

type durationBinding struct {
	target           *time.Duration
	yamlRaw, yamlKey string
	env              string
	fallback         time.Duration
}

type positiveIntBinding struct {
	target   *int
	yamlPtr  *int
	yamlKey  string
	env      string
	fallback int
}

type parsedEnvInt struct {
	value int
	set   bool
}

type secretBinding struct {
	target      *string
	env         string
	fileEnv     string
	defaultFile string
}

func Load() (Config, error) {
	path := os.Getenv(ConfigFileEnv)
	if path == "" {
		return Config{}, fmt.Errorf("%w: %s is unset", ErrConfig, ConfigFileEnv)
	}

	return LoadFile(path)
}

func LoadFile(path string) (Config, error) {
	provider, err := openConfigProvider(path)
	if err != nil {
		return Config{}, err
	}

	var cfg Config

	popErr := provider.Get("").Populate(&cfg)
	if popErr != nil {
		return Config{}, fmt.Errorf("%w: populate %s: %w", ErrConfig, path, popErr)
	}

	applyErr := cfg.applyEnvOverrides()
	if applyErr != nil {
		return Config{}, applyErr
	}

	cfg.FillRuntimeDefaults()

	valErr := cfg.validate()
	if valErr != nil {
		return Config{}, valErr
	}

	return cfg, nil
}

func (cfg *Config) applyEnvOverrides() error {
	err := cfg.applyDurationBindings()
	if err != nil {
		return err
	}

	err = cfg.applyIntBindings()
	if err != nil {
		return err
	}

	err = cfg.applyStringBindings()
	if err != nil {
		return err
	}

	err = cfg.applySecretBindings()
	if err != nil {
		return err
	}

	cfg.RetentionEnabled, err = resolveBool(cfg.RetentionEnabled, RetentionEnabledEnv)

	return err
}

func (cfg *Config) applyDurationBindings() error {
	bindings := []durationBinding{
		{
			target:   &cfg.APIShutdownTimeout,
			yamlRaw:  cfg.APIShutdownTimeoutYAML,
			yamlKey:  "api_shutdown_timeout",
			env:      APIShutdownTimeoutEnv,
			fallback: DefaultAPIShutdownTimeout,
		},
		{
			target:   &cfg.WorkerShutdownTimeout,
			yamlRaw:  cfg.WorkerShutdownTimeoutYAML,
			yamlKey:  "worker_shutdown_timeout",
			env:      WorkerShutdownTimeoutEnv,
			fallback: DefaultWorkerShutdownTimeout,
		},
		{
			target:   &cfg.RelayInterval,
			yamlRaw:  cfg.RelayIntervalYAML,
			yamlKey:  "relay_interval",
			env:      RelayIntervalEnv,
			fallback: DefaultRelayInterval,
		},
		{
			target:   &cfg.HealingInterval,
			yamlRaw:  cfg.HealingIntervalYAML,
			yamlKey:  "healing_interval",
			env:      HealingIntervalEnv,
			fallback: DefaultHealingInterval,
		},
		{
			target:   &cfg.LeaseScanInterval,
			yamlRaw:  cfg.LeaseScanIntervalYAML,
			yamlKey:  "lease_scan_interval",
			env:      LeaseScanIntervalEnv,
			fallback: DefaultLeaseScanInterval,
		},
		{
			target:   &cfg.HTTPTimeout,
			yamlRaw:  cfg.HTTPTimeoutYAML,
			yamlKey:  "http_timeout",
			env:      HTTPTimeoutEnv,
			fallback: DefaultHTTPTimeout,
		},
		{
			target:   &cfg.MongoOutcomeTimeout,
			yamlRaw:  cfg.MongoOutcomeTimeoutYAML,
			yamlKey:  "mongo_outcome_timeout",
			env:      MongoOutcomeTimeoutEnv,
			fallback: DefaultMongoOutcomeTimeout,
		},
		{
			target:   &cfg.PublishConfirmTimeout,
			yamlRaw:  cfg.PublishConfirmTimeoutYAML,
			yamlKey:  "publish_confirm_timeout",
			env:      PublishConfirmTimeoutEnv,
			fallback: DefaultPublishConfirmTimeout,
		},
		{
			target:   &cfg.ClaimLease,
			yamlRaw:  cfg.ClaimLeaseYAML,
			yamlKey:  "claim_lease",
			env:      ClaimLeaseEnv,
			fallback: DefaultClaimLease,
		},
	}

	return applyBindings(bindings, applyDurationBinding)
}

func (cfg *Config) applyIntBindings() error {
	nonNegBindings := []envBinding[int]{
		{target: &cfg.MaxRequestBytes, env: MaxRequestBytesEnv, fallback: DefaultMaxRequestBytes},
		{target: &cfg.MaxPayloadBytes, env: MaxPayloadBytesEnv, fallback: DefaultMaxPayloadBytes},
		{target: &cfg.JSONMaxDepth, env: JSONMaxDepthEnv, fallback: DefaultJSONMaxDepth},
		{target: &cfg.RateLimitRPM, env: RateLimitRPMEnv, fallback: DefaultRateLimitRPM},
		{target: &cfg.RateLimitBurst, env: RateLimitBurstEnv, fallback: DefaultRateLimitBurst},
		{target: &cfg.TrustXFFHops, env: TrustXFFHopsEnv, fallback: 0},
		{target: &cfg.RetentionDays, env: RetentionDaysEnv, fallback: 0},
	}

	err := applyBindings(nonNegBindings, applyIntBinding)
	if err != nil {
		return err
	}

	positiveBindings := []positiveIntBinding{
		{
			target:   &cfg.Prefetch,
			yamlPtr:  cfg.PrefetchYAML,
			yamlKey:  "prefetch",
			env:      PrefetchEnv,
			fallback: 1,
		},
		{
			target:   &cfg.MaxResponseBytes,
			yamlPtr:  cfg.MaxResponseBytesYAML,
			yamlKey:  "max_response_bytes",
			env:      MaxResponseBytesEnv,
			fallback: DefaultMaxResponseBytes,
		},
		{
			target:   &cfg.ReplayMax,
			yamlPtr:  cfg.ReplayMaxYAML,
			yamlKey:  "replay_max",
			env:      ReplayMaxEnv,
			fallback: DefaultReplayMax,
		},
	}

	return applyBindings(positiveBindings, applyPositiveIntBinding)
}

func (cfg *Config) applyStringBindings() error {
	bindings := []envBinding[string]{
		{target: &cfg.HTTPAddr, env: HTTPAddrEnv, fallback: DefaultHTTPAddr},
		{target: &cfg.MongoDatabase, env: MongoDatabaseEnv, fallback: "hopper"},
		{target: &cfg.MongoJobsCollection, env: MongoJobsCollectionEnv, fallback: "jobs"},
		{target: &cfg.WorkerID, env: WorkerIDEnv, fallback: ""},
		{target: &cfg.QueueJobs, env: QueueJobsEnv, fallback: domain.QueueJobs},
		{target: &cfg.QueueDLQ, env: QueueDLQEnv, fallback: domain.QueueDLQ},
		{target: &cfg.ExchangeDelay, env: ExchangeDelayEnv, fallback: ""},
	}

	return applyBindings(bindings, applyStringBinding)
}

func (cfg *Config) applySecretBindings() error {
	bindings := []secretBinding{
		{
			target:      &cfg.APIToken,
			env:         APITokenEnv,
			fileEnv:     APITokenFileEnv,
			defaultFile: DefaultAPITokenFile,
		},
		{
			target:      &cfg.MongoURI,
			env:         MongoURIEnv,
			fileEnv:     MongoURIFileEnv,
			defaultFile: DefaultMongoURIFile,
		},
		{
			target:      &cfg.AMQPURI,
			env:         AMQPURIEnv,
			fileEnv:     AMQPURIFileEnv,
			defaultFile: DefaultAMQPURIFile,
		},
	}

	return applyBindings(bindings, applySecretBinding)
}

func openConfigProvider(path string) (config.Provider, error) {
	clean := filepath.Clean(path)
	dir := filepath.Dir(clean)
	name := filepath.Base(clean)

	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("%w: read %s: %w", ErrConfig, path, err)
	}

	defer func() {
		_ = root.Close()
	}()

	info, err := root.Stat(name)
	if err != nil {
		return nil, fmt.Errorf("%w: read %s: %w", ErrConfig, path, err)
	}

	if info.IsDir() {
		return nil, fmt.Errorf("%w: read %s: path is a directory", ErrConfig, path)
	}

	file, err := root.Open(name)
	if err != nil {
		return nil, fmt.Errorf("%w: read %s: %w", ErrConfig, path, err)
	}

	provider, parseErr := config.NewYAML(config.RawSource(file))
	closeErr := file.Close()

	if parseErr != nil {
		return nil, fmt.Errorf("%w: read %s: %w", ErrConfig, path, errors.Join(parseErr, closeErr))
	}

	if closeErr != nil {
		return nil, fmt.Errorf("%w: close %s: %w", ErrConfig, path, closeErr)
	}

	return provider, nil
}

func applyBindings[B any](bindings []B, apply func(B) error) error {
	for _, binding := range bindings {
		err := apply(binding)
		if err != nil {
			return err
		}
	}

	return nil
}

func applyDurationBinding(binding durationBinding) error {
	raw := binding.yamlRaw
	source := binding.yamlKey

	if env := os.Getenv(binding.env); env != "" {
		raw = env
		source = binding.env
	}

	if raw == "" {
		*binding.target = binding.fallback

		return nil
	}

	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("%w: parse %s %q: %w", ErrConfig, source, raw, err)
	}

	if parsed <= 0 {
		return fmt.Errorf("%w: %s must be positive", ErrConfig, source)
	}

	*binding.target = parsed

	return nil
}

func applyIntBinding(binding envBinding[int]) error {
	parsed, err := parseEnvInt(binding.env, 0)
	if err != nil {
		return err
	}

	if parsed.set {
		*binding.target = parsed.value

		return nil
	}

	if *binding.target == 0 {
		*binding.target = binding.fallback

		return nil
	}

	if *binding.target < 0 {
		return fmt.Errorf("%w: %s must be >= 0", ErrConfig, binding.env)
	}

	return nil
}

func applyPositiveIntBinding(binding positiveIntBinding) error {
	parsed, err := parseEnvInt(binding.env, 1)
	if err != nil {
		return err
	}

	if parsed.set {
		*binding.target = parsed.value

		return nil
	}

	if binding.yamlPtr == nil {
		*binding.target = binding.fallback

		return nil
	}

	if *binding.yamlPtr < 1 {
		return fmt.Errorf("%w: %s must be >= 1", ErrConfig, binding.yamlKey)
	}

	*binding.target = *binding.yamlPtr

	return nil
}

func applyStringBinding(binding envBinding[string]) error {
	if raw := os.Getenv(binding.env); raw != "" {
		*binding.target = raw

		return nil
	}

	if *binding.target == "" {
		*binding.target = binding.fallback
	}

	return nil
}

func applySecretBinding(binding secretBinding) error {
	if raw := os.Getenv(binding.env); raw != "" {
		*binding.target = raw

		return nil
	}

	if filePath := os.Getenv(binding.fileEnv); filePath != "" {
		val, err := readSecretFile(filePath)
		if err != nil {
			return fmt.Errorf("%w: %s: %w", ErrConfig, binding.fileEnv, err)
		}

		*binding.target = val

		return nil
	}

	if binding.defaultFile != "" {
		val, err := readSecretFile(binding.defaultFile)
		if err == nil {
			*binding.target = val

			return nil
		}

		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %s: %w", ErrConfig, binding.defaultFile, err)
		}
	}

	return nil
}

func readSecretFile(path string) (string, error) {
	clean := filepath.Clean(path)
	dir := filepath.Dir(clean)
	name := filepath.Base(clean)

	root, err := os.OpenRoot(dir)
	if err != nil {
		return "", fmt.Errorf("open root %s: %w", dir, err)
	}

	defer func() {
		_ = root.Close()
	}()

	info, err := root.Stat(name)
	if err != nil {
		return "", fmt.Errorf("stat %s: %w", path, err)
	}

	if info.IsDir() {
		return "", fmt.Errorf("%w: %s is a directory", ErrConfig, path)
	}

	file, err := root.Open(name)
	if err != nil {
		return "", fmt.Errorf("open %s: %w", path, err)
	}

	data, readErr := io.ReadAll(io.LimitReader(file, maxSecretFileBytes+1))
	closeErr := file.Close()

	if readErr != nil {
		return "", fmt.Errorf("read %s: %w", path, errors.Join(readErr, closeErr))
	}

	if closeErr != nil {
		return "", fmt.Errorf("close %s: %w", path, closeErr)
	}

	if len(data) > maxSecretFileBytes {
		return "", fmt.Errorf("%w: %s exceeds %d bytes", ErrConfig, path, maxSecretFileBytes)
	}

	return strings.TrimSpace(string(data)), nil
}

func parseEnvInt(envName string, minVal int) (parsedEnvInt, error) {
	raw := os.Getenv(envName)
	if raw == "" {
		return parsedEnvInt{}, nil
	}

	parsed, err := strconv.Atoi(raw)
	if err != nil {
		return parsedEnvInt{}, fmt.Errorf("%w: parse %s %q: %w", ErrConfig, envName, raw, err)
	}

	if parsed < minVal {
		return parsedEnvInt{}, fmt.Errorf("%w: %s must be >= %d", ErrConfig, envName, minVal)
	}

	return parsedEnvInt{value: parsed, set: true}, nil
}

func resolveBool(yamlVal bool, envName string) (bool, error) {
	raw := os.Getenv(envName)
	if raw == "" {
		return yamlVal, nil
	}

	switch raw {
	case "true", "1":
		return true, nil

	case "false", "0":
		return false, nil

	default:
		return false, fmt.Errorf("%w: parse %s %q", ErrConfig, envName, raw)
	}
}
