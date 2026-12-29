package platform_test

import (
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/flexer2006/hopper/internal/platform"
	"github.com/flexer2006/hopper/internal/testutil"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestLoadFileTokenLength(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	shortPath := filepath.Join(dir, "short.yaml")
	shortBody := "api_token: " + strings.Repeat("a", platform.MinAPITokenBytes-1) + "\n"
	writeErr := os.WriteFile(shortPath, []byte(shortBody), 0o600)
	if writeErr != nil {
		t.Fatal(writeErr)
	}

	_, err := platform.LoadFile(shortPath)
	if !errors.Is(err, platform.ErrAPIToken) {
		t.Fatalf("LoadFile(31-byte token) err = %v, want ErrAPIToken", err)
	}

	token := testutil.ValidToken()
	okPath, writeErr := testutil.WriteTempConfig(dir, token)
	if writeErr != nil {
		t.Fatal(writeErr)
	}

	cfg, err := platform.LoadFile(okPath)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.APIToken != token {
		t.Fatalf("APIToken = %q", cfg.APIToken)
	}
}

func TestLoadFileClaimLeaseBoundaryFR46(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	exactPath := filepath.Join(dir, "exact.yaml")
	exactBody := testutil.MinimalYAML(testutil.ValidToken()) + "claim_lease: 25s\n"
	if err := os.WriteFile(exactPath, []byte(exactBody), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := platform.LoadFile(exactPath)
	if err != nil {
		t.Fatalf("LoadFile(claim_lease == AttemptBudget) err = %v, want nil", err)
	}
	if cfg.ClaimLease != cfg.AttemptBudget() {
		t.Fatalf("ClaimLease=%s AttemptBudget=%s, want equal", cfg.ClaimLease, cfg.AttemptBudget())
	}

	belowPath := filepath.Join(dir, "below.yaml")
	belowBody := testutil.MinimalYAML(testutil.ValidToken()) + "claim_lease: 24999999999ns\n"
	if err := os.WriteFile(belowPath, []byte(belowBody), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := platform.LoadFile(belowPath); !errors.Is(err, platform.ErrConfig) {
		t.Fatalf("LoadFile(claim_lease < AttemptBudget) err = %v, want ErrConfig", err)
	}
}

func TestLoadEnvOverlay(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "hopper.yaml")

	writeErr := os.WriteFile(path, []byte("api_token: short\n"), 0o600)
	if writeErr != nil {
		t.Fatal(writeErr)
	}

	t.Setenv(platform.ConfigFileEnv, path)
	t.Setenv(platform.APITokenEnv, testutil.ValidToken())

	cfg, err := platform.Load()
	if err != nil {
		t.Fatal(err)
	}

	if cfg.APIToken != testutil.ValidToken() {
		t.Fatalf("APIToken = %q", cfg.APIToken)
	}

	if cfg.APIShutdownTimeout != platform.DefaultAPIShutdownTimeout {
		t.Fatalf("APIShutdownTimeout = %s", cfg.APIShutdownTimeout)
	}

	if cfg.WorkerShutdownTimeout != platform.DefaultWorkerShutdownTimeout {
		t.Fatalf("WorkerShutdownTimeout = %s", cfg.WorkerShutdownTimeout)
	}

	if cfg.RelayInterval != platform.DefaultRelayInterval {
		t.Fatalf("RelayInterval = %s", cfg.RelayInterval)
	}

	if cfg.HealingInterval != platform.DefaultHealingInterval {
		t.Fatalf("HealingInterval = %s", cfg.HealingInterval)
	}

	if cfg.LeaseScanInterval != platform.DefaultLeaseScanInterval {
		t.Fatalf("LeaseScanInterval = %s", cfg.LeaseScanInterval)
	}

	if cfg.HTTPAddr != platform.DefaultHTTPAddr {
		t.Fatalf("HTTPAddr = %q", cfg.HTTPAddr)
	}

	if cfg.MaxRequestBytes != platform.DefaultMaxRequestBytes || cfg.JSONMaxDepth != platform.DefaultJSONMaxDepth {
		t.Fatalf("http limits request=%d depth=%d", cfg.MaxRequestBytes, cfg.JSONMaxDepth)
	}

	if cfg.RateLimitRPM != platform.DefaultRateLimitRPM || cfg.TrustXFFHops != 0 {
		t.Fatalf("rate rpm=%d xff=%d", cfg.RateLimitRPM, cfg.TrustXFFHops)
	}
}

func TestLoadMissingPath(t *testing.T) {
	t.Setenv(platform.ConfigFileEnv, "")

	_, err := platform.Load()
	if !errors.Is(err, platform.ErrConfig) {
		t.Fatalf("Load() err = %v, want ErrConfig", err)
	}
}

func TestNewLogger(t *testing.T) {
	t.Parallel()

	log, err := platform.NewLogger(new(platform.Config{LogLevel: "info"}))
	if err != nil {
		t.Fatal(err)
	}
	if log == nil {
		t.Fatal("NewLogger() returned nil logger")
	}

	platform.SyncLogger(log)

	_, err = platform.NewLogger(new(platform.Config{LogLevel: "not-a-level"}))
	if err == nil {
		t.Fatal("expected parse error")
	}
}

func TestLoadFileTimeouts(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "hopper.yaml")
	body := testutil.MinimalYAML(testutil.ValidToken()) +
		"api_shutdown_timeout: 7s\nworker_shutdown_timeout: 11s\n"

	writeErr := os.WriteFile(path, []byte(body), 0o600)
	if writeErr != nil {
		t.Fatal(writeErr)
	}

	cfg, err := platform.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.APIShutdownTimeout != 7*time.Second {
		t.Fatalf("APIShutdownTimeout = %s, want 7s", cfg.APIShutdownTimeout)
	}

	if cfg.WorkerShutdownTimeout != 11*time.Second {
		t.Fatalf("WorkerShutdownTimeout = %s, want 11s", cfg.WorkerShutdownTimeout)
	}

	if platform.APIStopTimeout(&cfg) != 7*time.Second {
		t.Fatalf("APIStopTimeout() = %s, want 7s", platform.APIStopTimeout(&cfg))
	}

	if platform.WorkerStopTimeout(&cfg) != 11*time.Second {
		t.Fatalf("WorkerStopTimeout() = %s, want 11s", platform.WorkerStopTimeout(&cfg))
	}
}

func TestLoadTimeoutEnvOverlay(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "hopper.yaml")
	body := testutil.MinimalYAML(testutil.ValidToken()) +
		"api_shutdown_timeout: 7s\nworker_shutdown_timeout: 11s\n"

	writeErr := os.WriteFile(path, []byte(body), 0o600)
	if writeErr != nil {
		t.Fatal(writeErr)
	}

	t.Setenv(platform.ConfigFileEnv, path)
	t.Setenv(platform.APIShutdownTimeoutEnv, "3s")
	t.Setenv(platform.WorkerShutdownTimeoutEnv, "4s")

	cfg, err := platform.Load()
	if err != nil {
		t.Fatal(err)
	}

	if cfg.APIShutdownTimeout != 3*time.Second {
		t.Fatalf("APIShutdownTimeout = %s, want 3s", cfg.APIShutdownTimeout)
	}

	if cfg.WorkerShutdownTimeout != 4*time.Second {
		t.Fatalf("WorkerShutdownTimeout = %s, want 4s", cfg.WorkerShutdownTimeout)
	}
}

func TestLoadRelayIntervalEnvOverlay(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "hopper.yaml")
	body := testutil.MinimalYAML(testutil.ValidToken()) +
		"relay_interval: 3s\nhealing_interval: 45s\nlease_scan_interval: 8s\n"

	writeErr := os.WriteFile(path, []byte(body), 0o600)
	if writeErr != nil {
		t.Fatal(writeErr)
	}

	t.Setenv(platform.ConfigFileEnv, path)
	t.Setenv(platform.RelayIntervalEnv, "1s")
	t.Setenv(platform.HealingIntervalEnv, "9s")
	t.Setenv(platform.LeaseScanIntervalEnv, "2s")

	cfg, err := platform.Load()
	if err != nil {
		t.Fatal(err)
	}

	if cfg.RelayInterval != time.Second {
		t.Fatalf("RelayInterval = %s, want 1s", cfg.RelayInterval)
	}

	if cfg.HealingInterval != 9*time.Second {
		t.Fatalf("HealingInterval = %s, want 9s", cfg.HealingInterval)
	}

	if cfg.LeaseScanInterval != 2*time.Second {
		t.Fatalf("LeaseScanInterval = %s, want 2s", cfg.LeaseScanInterval)
	}
}

func TestLoadFileLeaseScanIntervalYAML(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "hopper.yaml")
	body := testutil.MinimalYAML(testutil.ValidToken()) + "lease_scan_interval: 8s\n"

	writeErr := os.WriteFile(path, []byte(body), 0o600)
	if writeErr != nil {
		t.Fatal(writeErr)
	}

	cfg, err := platform.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.LeaseScanInterval != 8*time.Second {
		t.Fatalf("LeaseScanInterval = %s, want 8s", cfg.LeaseScanInterval)
	}
}

func TestLoadHTTPAddrEnvOverlay(t *testing.T) {
	dir := t.TempDir()
	path, writeErr := testutil.WriteTempConfig(dir, testutil.ValidToken())
	if writeErr != nil {
		t.Fatal(writeErr)
	}

	t.Setenv(platform.ConfigFileEnv, path)
	t.Setenv(platform.HTTPAddrEnv, "127.0.0.1:0")
	t.Setenv(platform.RateLimitRPMEnv, "50")
	t.Setenv(platform.TrustXFFHopsEnv, "2")

	cfg, err := platform.Load()
	if err != nil {
		t.Fatal(err)
	}

	if cfg.HTTPAddr != "127.0.0.1:0" {
		t.Fatalf("HTTPAddr = %q", cfg.HTTPAddr)
	}

	if cfg.RateLimitRPM != 50 || cfg.TrustXFFHops != 2 {
		t.Fatalf("rpm=%d hops=%d", cfg.RateLimitRPM, cfg.TrustXFFHops)
	}
}

func TestLoadInfrastructureConfig(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "hopper.yaml")
	body := testutil.MinimalYAML(testutil.ValidToken()) +
		"mongo_uri: mongodb://mongo:27017/?replicaSet=rs0\n" +
		"amqp_uri: amqp://guest:***@rabbitmq:5672/\n" +
		"mongo_database: custom\n" +
		"mongo_jobs_collection: queued_jobs\n" +
		"prefetch: 4\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := platform.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.MongoURI == "" || cfg.AMQPURI == "" || cfg.MongoDatabase != "custom" ||
		cfg.MongoJobsCollection != "queued_jobs" ||
		cfg.Prefetch != 4 {
		t.Fatalf("infrastructure config = %+v", cfg)
	}
}

func TestLoadInfrastructureEnvOverlay(t *testing.T) {
	dir := t.TempDir()
	path, writeErr := testutil.WriteTempConfig(dir, testutil.ValidToken())
	if writeErr != nil {
		t.Fatal(writeErr)
	}

	t.Setenv(platform.ConfigFileEnv, path)
	t.Setenv(platform.MongoURIEnv, "mongodb://mongo:27017/?replicaSet=rs0")
	t.Setenv(platform.AMQPURIEnv, "amqp://guest:guest@rabbitmq:5672/")
	t.Setenv(platform.MongoDatabaseEnv, "envdb")
	t.Setenv(platform.MongoJobsCollectionEnv, "envjobs")
	t.Setenv(platform.PrefetchEnv, "7")

	cfg, err := platform.Load()
	if err != nil {
		t.Fatal(err)
	}

	if cfg.MongoDatabase != "envdb" || cfg.MongoJobsCollection != "envjobs" || cfg.Prefetch != 7 {
		t.Fatalf("env infrastructure config = %+v", cfg)
	}
}

func TestLoadPrefetchEnvOverridesInvalidYAML(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "hopper.yaml")
	body := testutil.MinimalYAML(testutil.ValidToken()) + "prefetch: -1\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv(platform.ConfigFileEnv, path)
	t.Setenv(platform.PrefetchEnv, "4")

	cfg, err := platform.Load()
	if err != nil {
		t.Fatal(err)
	}

	if cfg.Prefetch != 4 {
		t.Fatalf("Prefetch = %d, want 4", cfg.Prefetch)
	}
}

func TestConfigValidateInfrastructure(t *testing.T) {
	t.Parallel()

	valid := platform.Config{MongoURI: "mongo", AMQPURI: "amqp"}
	if err := valid.ValidateInfrastructure(); err != nil {
		t.Fatalf("ValidateInfrastructure() unexpected error: %v", err)
	}

	missing := platform.Config{}
	if err := missing.ValidateInfrastructure(); !errors.Is(err, platform.ErrConfig) {
		t.Fatalf("ValidateInfrastructure() error = %v, want ErrConfig", err)
	}
}

func TestLoadRejectsZeroJSONDepthEnv(t *testing.T) {
	dir := t.TempDir()
	path, writeErr := testutil.WriteTempConfig(dir, testutil.ValidToken())
	if writeErr != nil {
		t.Fatal(writeErr)
	}

	t.Setenv(platform.ConfigFileEnv, path)
	t.Setenv(platform.JSONMaxDepthEnv, "0")

	_, err := platform.Load()
	if !errors.Is(err, platform.ErrConfig) {
		t.Fatalf("Load() err = %v, want ErrConfig", err)
	}
}

func TestLoadFileAcceptsHopperExampleYAML(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "api_token")
	mongoFile := filepath.Join(dir, "mongo_uri")
	amqpFile := filepath.Join(dir, "amqp_uri")

	if err := os.WriteFile(tokenFile, []byte(testutil.ValidToken()+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(mongoFile, []byte("mongodb://mongo:27017/?replicaSet=rs0\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	amqpURI := fmt.Sprintf("amqp://hopper:%s@rabbitmq:5672/\n", "example-value")
	if err := os.WriteFile(amqpFile, []byte(amqpURI), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv(platform.APITokenFileEnv, tokenFile)
	t.Setenv(platform.MongoURIFileEnv, mongoFile)
	t.Setenv(platform.AMQPURIFileEnv, amqpFile)

	root := testutil.ModuleRoot(t)
	cfg, err := platform.LoadFile(filepath.Join(root, "deploy", "hopper.example.yaml"))
	if err != nil {
		t.Fatalf("LoadFile(hopper.example.yaml) = %v", err)
	}

	if cfg.MongoURI == "" || cfg.AMQPURI == "" || cfg.Prefetch != 1 || cfg.MongoDatabase != "hopper" {
		t.Fatalf("example yaml infrastructure = uri:%t amqp:%t db=%q prefetch=%d",
			cfg.MongoURI != "", cfg.AMQPURI != "", cfg.MongoDatabase, cfg.Prefetch)
	}

	if cfg.ClaimLease != platform.DefaultClaimLease || cfg.HTTPTimeout != platform.DefaultHTTPTimeout ||
		cfg.PublishConfirmTimeout != platform.DefaultPublishConfirmTimeout ||
		cfg.MaxResponseBytes != platform.DefaultMaxResponseBytes || cfg.ReplayMax != platform.DefaultReplayMax {
		t.Fatalf("example yaml knobs = lease=%s http=%s confirm=%s maxBody=%d replay=%d",
			cfg.ClaimLease, cfg.HTTPTimeout, cfg.PublishConfirmTimeout, cfg.MaxResponseBytes, cfg.ReplayMax)
	}
}

func TestLoadFileRejects(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name  string
		extra string
	}{
		{name: "non-positive lease scan", extra: "lease_scan_interval: 0s\n"},
		{name: "non-positive timeout", extra: "api_shutdown_timeout: 0s\n"},
		{name: "partial infrastructure", extra: "mongo_uri: mongodb://mongo:27017/?replicaSet=rs0\n"},
		{
			name: "zero prefetch",
			extra: "mongo_uri: mongodb://mongo:27017/?replicaSet=rs0\n" +
				"amqp_uri: amqp://guest:***@rabbitmq:5672/\n" +
				"prefetch: 0\n",
		},
		{name: "unknown key", extra: "not_a_hopper_key: 1\n"},
		{name: "retention enabled", extra: "retention_enabled: true\n"},
		{name: "claim lease below FR-46", extra: "claim_lease: 10s\n"},
		{name: "zero replay max", extra: "replay_max: 0\n"},
		{name: "wrong queue name", extra: "queue_jobs: other\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "hopper.yaml")
			body := testutil.MinimalYAML(testutil.ValidToken()) + tc.extra
			if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}

			_, err := platform.LoadFile(path)
			if !errors.Is(err, platform.ErrConfig) {
				t.Fatalf("LoadFile(%s) err = %v, want ErrConfig", tc.name, err)
			}
		})
	}
}

func TestLoadFileAppliesWorkerKnobs(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "hopper.yaml")
	body := testutil.MinimalYAML(testutil.ValidToken()) +
		"claim_lease: 40s\n" +
		"http_timeout: 12s\n" +
		"mongo_outcome_timeout: 6s\n" +
		"publish_confirm_timeout: 7s\n" +
		"max_response_bytes: 2048\n" +
		"worker_id: hopper-a\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := platform.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.ClaimLease != 40*time.Second || cfg.HTTPTimeout != 12*time.Second ||
		cfg.MongoOutcomeTimeout != 6*time.Second || cfg.PublishConfirmTimeout != 7*time.Second ||
		cfg.MaxResponseBytes != 2048 || cfg.WorkerID != "hopper-a" {
		t.Fatalf("worker knobs = %+v", cfg)
	}

	if cfg.AttemptBudget() != 12*time.Second+6*time.Second+7*time.Second+5*time.Second {
		t.Fatalf("AttemptBudget() = %s", cfg.AttemptBudget())
	}
}

func TestLoadFilePopulatesRuntimeDefaults(t *testing.T) {
	t.Parallel()

	path, err := testutil.WriteTempConfig(t.TempDir(), testutil.ValidToken())
	if err != nil {
		t.Fatal(err)
	}

	cfg, err := platform.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	after := cfg
	(&after).FillRuntimeDefaults()

	if after != cfg {
		t.Fatalf("LoadFile did not leave Config immutable under FillRuntimeDefaults: %+v vs %+v", cfg, after)
	}
}

func TestFillRuntimeDefaults(t *testing.T) {
	t.Parallel()

	var nilCfg *platform.Config
	nilCfg.FillRuntimeDefaults()

	cfg := new(platform.Config)
	cfg.FillRuntimeDefaults()

	if cfg.HTTPTimeout != platform.DefaultHTTPTimeout ||
		cfg.MongoOutcomeTimeout != platform.DefaultMongoOutcomeTimeout ||
		cfg.PublishConfirmTimeout != platform.DefaultPublishConfirmTimeout ||
		cfg.ClaimLease != platform.DefaultClaimLease ||
		cfg.MaxResponseBytes != platform.DefaultMaxResponseBytes ||
		cfg.ReplayMax != platform.DefaultReplayMax ||
		cfg.QueueJobs == "" || cfg.QueueDLQ == "" {
		t.Fatalf("FillRuntimeDefaults() = %+v", cfg)
	}

	cfg.PublishConfirmTimeout = 9 * time.Second
	cfg.FillRuntimeDefaults()

	if cfg.PublishConfirmTimeout != 9*time.Second {
		t.Fatalf("FillRuntimeDefaults() overwrote custom PublishConfirmTimeout = %s", cfg.PublishConfirmTimeout)
	}
}

func TestConfigJSONMarshalOmitsSecrets(t *testing.T) {
	t.Parallel()

	const (
		tokenVal   = "example-value-0123456789abcdef012345"
		mongoInput = "alpha-example-value"
		amqpInput  = "beta-example-value"
	)

	mongoURI := fmt.Sprintf("mongodb://hopper:%s@mongo:27017/hopper?replicaSet=rs0", mongoInput)
	amqpURI := fmt.Sprintf("amqp://hopper:%s@rabbitmq:5672/", amqpInput)

	cfg := platform.Config{
		APIToken:      tokenVal,
		MongoURI:      mongoURI,
		AMQPURI:       amqpURI,
		HTTPAddr:      ":9999",
		MongoDatabase: "hopper",
		LogLevel:      "info",
	}

	raw, err := jsonv2.Marshal(&cfg, json.FormatDurationAsNano(true))
	if err != nil {
		t.Fatalf("jsonv2.Marshal() err = %v", err)
	}

	serialized := string(raw)
	for _, hidden := range [...]string{tokenVal, mongoURI, amqpURI, mongoInput, amqpInput} {
		if strings.Contains(serialized, hidden) {
			t.Fatalf("jsonv2.Marshal() leaked %q in %s", hidden, serialized)
		}
	}

	var decoded map[string]any
	if err := jsonv2.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("jsonv2.Unmarshal() err = %v", err)
	}

	for _, forbiddenKey := range [...]string{"APIToken", "api_token", "MongoURI", "mongo_uri", "AMQPURI", "amqp_uri"} {
		if _, exists := decoded[forbiddenKey]; exists {
			t.Fatalf("jsonv2.Marshal() included forbidden key %q", forbiddenKey)
		}
	}

	if decoded["http_addr"] != ":9999" || decoded["mongo_database"] != "hopper" {
		t.Fatalf("jsonv2.Marshal() missing expected public fields: %+v", decoded)
	}
}

func TestConfigSanitizedURIs(t *testing.T) {
	t.Parallel()

	var nilCfg *platform.Config
	if got := nilCfg.SanitizedMongoURI(); got != "" {
		t.Fatalf("nil.SanitizedMongoURI() = %q, want empty", got)
	}

	if got := nilCfg.SanitizedAMQPURI(); got != "" {
		t.Fatalf("nil.SanitizedAMQPURI() = %q, want empty", got)
	}

	emptyCfg := new(platform.Config)
	if got := emptyCfg.SanitizedMongoURI(); got != "" {
		t.Fatalf("empty.SanitizedMongoURI() = %q, want empty", got)
	}

	if got := emptyCfg.SanitizedAMQPURI(); got != "" {
		t.Fatalf("empty.SanitizedAMQPURI() = %q, want empty", got)
	}

	const (
		mongoInput = "alpha-example-value"
		amqpInput  = "beta-example-value"
	)

	validCfg := &platform.Config{
		MongoURI: fmt.Sprintf("  mongodb://hopper:%s@mongo:27017/hopper?replicaSet=rs0  ", mongoInput),
		AMQPURI:  fmt.Sprintf("  amqp://hopper:%s@rabbitmq:5672/  ", amqpInput),
	}

	wantMongo := fmt.Sprintf("mongodb://hopper:%s@mongo:27017/hopper?replicaSet=rs0", "xxxxx")
	gotMongo := validCfg.SanitizedMongoURI()
	if gotMongo != wantMongo || strings.Contains(gotMongo, mongoInput) {
		t.Fatalf("SanitizedMongoURI() = %q, want %q", gotMongo, wantMongo)
	}

	wantAMQP := fmt.Sprintf("amqp://hopper:%s@rabbitmq:5672/", "xxxxx")
	gotAMQP := validCfg.SanitizedAMQPURI()
	if gotAMQP != wantAMQP || strings.Contains(gotAMQP, amqpInput) {
		t.Fatalf("SanitizedAMQPURI() = %q, want %q", gotAMQP, wantAMQP)
	}

	invalidCfg := &platform.Config{
		MongoURI: "://bad-mongo-url",
		AMQPURI:  "amqp://user@\x7f",
	}

	if got := invalidCfg.SanitizedMongoURI(); got != "[INVALID_URL]" {
		t.Fatalf("invalid SanitizedMongoURI() = %q, want [INVALID_URL]", got)
	}

	if got := invalidCfg.SanitizedAMQPURI(); got != "[INVALID_URL]" {
		t.Fatalf("invalid SanitizedAMQPURI() = %q, want [INVALID_URL]", got)
	}
}

func TestLoadSecretFiles(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "hopper.yaml")
	if err := os.WriteFile(cfgPath, []byte("http_addr: \":8080\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	tokenFile := filepath.Join(dir, "api_token")
	mongoFile := filepath.Join(dir, "mongo_uri")
	amqpFile := filepath.Join(dir, "amqp_uri")

	wantToken := testutil.ValidToken()
	wantMongo := fmt.Sprintf("mongodb://hopper:%s@mongo:27017/?replicaSet=rs0", "example-value")
	wantAMQP := fmt.Sprintf("amqp://hopper:%s@rabbitmq:5672/", "example-value")

	if err := os.WriteFile(tokenFile, []byte("  "+wantToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(mongoFile, []byte(wantMongo+"\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(amqpFile, []byte("\t"+wantAMQP+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv(platform.ConfigFileEnv, cfgPath)
	t.Setenv(platform.APITokenFileEnv, tokenFile)
	t.Setenv(platform.MongoURIFileEnv, mongoFile)
	t.Setenv(platform.AMQPURIFileEnv, amqpFile)

	cfg, err := platform.Load()
	if err != nil {
		t.Fatalf("Load() err = %v", err)
	}

	if cfg.APIToken != wantToken {
		t.Fatalf("APIToken = %q, want %q", cfg.APIToken, wantToken)
	}

	if cfg.MongoURI != wantMongo {
		t.Fatalf("MongoURI = %q, want %q", cfg.MongoURI, wantMongo)
	}

	if cfg.AMQPURI != wantAMQP {
		t.Fatalf("AMQPURI = %q, want %q", cfg.AMQPURI, wantAMQP)
	}
}

func TestLoadSecretFileErrors(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "hopper.yaml")
	if err := os.WriteFile(cfgPath, []byte("http_addr: \":8080\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	tokenFile := filepath.Join(dir, "api_token")
	if err := os.WriteFile(tokenFile, []byte(testutil.ValidToken()), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv(platform.ConfigFileEnv, cfgPath)
	t.Setenv(platform.APITokenFileEnv, filepath.Join(dir, "missing"))

	if _, err := platform.Load(); !errors.Is(err, platform.ErrConfig) {
		t.Fatalf("Load(missing token file) err = %v, want ErrConfig", err)
	}

	t.Setenv(platform.APITokenFileEnv, dir)

	if _, err := platform.Load(); !errors.Is(err, platform.ErrConfig) {
		t.Fatalf("Load(dir as token file) err = %v, want ErrConfig", err)
	}

	t.Setenv(platform.APITokenFileEnv, tokenFile)
	t.Setenv(platform.MongoURIFileEnv, filepath.Join(dir, "missing_mongo"))

	if _, err := platform.Load(); !errors.Is(err, platform.ErrConfig) {
		t.Fatalf("Load(missing mongo file) err = %v, want ErrConfig", err)
	}
}

func TestLoadEnvOverridesSecretFile(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "hopper.yaml")
	if err := os.WriteFile(cfgPath, []byte("http_addr: \":8080\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv(platform.ConfigFileEnv, cfgPath)
	t.Setenv(platform.APITokenFileEnv, filepath.Join(dir, "missing_ignored"))
	t.Setenv(platform.APITokenEnv, testutil.ValidToken())

	cfg, err := platform.Load()
	if err != nil {
		t.Fatalf("Load() err = %v", err)
	}

	if cfg.APIToken != testutil.ValidToken() {
		t.Fatalf("APIToken = %q, want %q", cfg.APIToken, testutil.ValidToken())
	}
}
