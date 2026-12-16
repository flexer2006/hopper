//go:build integration

package integration_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/goleak"
	"gopkg.in/yaml.v2"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/testutil"
)

type apiResponse struct {
	raw    []byte
	status int
}

type labConfig struct {
	APIToken   string
	MongoURI   string
	MongoDB    string
	AMQPURI    string
	Collection string
}

type channelPublisher struct {
	ch *amqp.Channel
}

const (
	healthzPath  = "/healthz"
	deployConfig = "deploy/hopper.yaml"
	maxHeldGet   = 256
)

var (
	redactSecrets = regexp.MustCompile(
		`(?i)(Bearer\s+\S+|mongodb(?:\+srv)?://[^@\s]+@|amqp://[^@\s]+@|api_token:\s*\S+)`,
	)
	defaultJobJSON = []byte(`{"type":"http_post","target":"https://example.com/","payload":{"n":1},"max_attempts":1}`)
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func loadLabConfig(t *testing.T) labConfig {
	t.Helper()

	raw, err := os.ReadFile(filepath.Join(testutil.ModuleRoot(t), deployConfig))
	if err != nil {
		t.Fatal(err)
	}

	var doc map[string]any

	err = yaml.Unmarshal(raw, &doc)
	if err != nil {
		t.Fatal(err)
	}

	cfg := labConfig{
		APIToken:   resolveSecret(t, doc, "api_token", "HOPPER_API_TOKEN_FILE", "deploy/secrets/hopper_api_token"),
		MongoURI:   loopbackMongo(resolveSecret(t, doc, "mongo_uri", "HOPPER_MONGO_URI_FILE", "deploy/secrets/hopper_mongo_uri")),
		MongoDB:    stringField(doc, "mongo_database"),
		AMQPURI:    loopbackAMQP(resolveSecret(t, doc, "amqp_uri", "HOPPER_AMQP_URI_FILE", "deploy/secrets/hopper_amqp_uri")),
		Collection: stringField(doc, "mongo_jobs_collection"),
	}

	if cfg.APIToken == "" || cfg.MongoURI == "" || cfg.MongoDB == "" || cfg.AMQPURI == "" {
		t.Fatal("deploy/hopper.yaml missing required fields")
	}

	return cfg
}

func resolveSecret(t *testing.T, doc map[string]any, yamlKey, envFileKey, secretRelPath string) string {
	t.Helper()

	if val := stringField(doc, yamlKey); val != "" {
		return val
	}

	if envPath := os.Getenv(envFileKey); envPath != "" {
		if raw, err := os.ReadFile(envPath); err == nil {
			if val := strings.TrimSpace(string(raw)); val != "" {
				return val
			}
		}
	}

	defaultPath := filepath.Join(testutil.ModuleRoot(t), secretRelPath)
	if raw, err := os.ReadFile(defaultPath); err == nil {
		return strings.TrimSpace(string(raw))
	}

	return ""
}

func stringField(doc map[string]any, key string) string {
	val, ok := doc[key]
	if !ok {
		return ""
	}

	s, ok := val.(string)
	if !ok {
		return ""
	}

	return s
}

func requireCompose(t *testing.T) labConfig {
	t.Helper()

	cfg := loadLabConfig(t)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	if !pollHealthz(ctx) {
		t.Skip("compose not up: healthz not 200 with mongo+amqp")
	}

	return cfg
}

func pollHealthz(ctx context.Context) bool {
	client := &http.Client{Timeout: 3 * time.Second}
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		if healthzUp(ctx, client) {
			return true
		}

		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
}

func healthzUp(ctx context.Context, client *http.Client) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiBase()+healthzPath, http.NoBody)
	if err != nil {
		return false
	}

	resp, err := client.Do(req)
	if err != nil {
		return false
	}

	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)

		return false
	}

	var body map[string]any

	err = jsonv2.UnmarshalRead(resp.Body, &body)
	if err != nil {
		return false
	}

	if body["status"] != "ok" {
		return false
	}

	checks, ok := body["checks"].(map[string]any)
	if !ok {
		return false
	}

	return checks["mongo"] == "up" && checks["amqp"] == "up"
}

func apiRequest(
	ctx context.Context,
	method, path, token, idemKey string,
	body []byte,
) (apiResponse, error) {
	var reader io.Reader = http.NoBody
	if body != nil {
		reader = bytes.NewReader(body)
	}

	req, err := http.NewRequestWithContext(ctx, method, apiBase()+path, reader)
	if err != nil {
		return apiResponse{}, err
	}

	req.Header.Set("Accept", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}

	client := &http.Client{Timeout: 15 * time.Second}

	resp, err := client.Do(req)
	if err != nil {
		return apiResponse{}, err
	}

	raw, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	out := apiResponse{raw: raw, status: resp.StatusCode}
	if readErr != nil {
		return out, readErr
	}

	return out, nil
}

func safeLogf(t *testing.T, format string, args ...any) {
	t.Helper()

	msg := redactSecrets.ReplaceAllString(fmt.Sprintf(format, args...), "[redacted]")
	t.Log(msg)
}

func drainQueueOnce(ch *amqp.Channel, queue string, match func(amqp.Delivery) bool, held *[]uint64) (bool, error) {
	for {
		msg, ok, err := ch.Get(queue, false)
		if err != nil {
			return false, err
		}

		if !ok {
			return false, nil
		}

		if match(msg) {
			return true, ch.Ack(msg.DeliveryTag, false)
		}

		*held = append(*held, msg.DeliveryTag)
		if len(*held) >= maxHeldGet {
			return false, fmt.Errorf("held %d unmatched messages on %s", len(*held), queue)
		}
	}
}

func nackHeld(ch *amqp.Channel, held []uint64) {
	for _, tag := range held {
		_ = ch.Nack(tag, false, true)
	}
}

func drainGetMatch(ctx context.Context, ch *amqp.Channel, queue string, match func(amqp.Delivery) bool) error {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	held := make([]uint64, 0, 8)

	defer func() { nackHeld(ch, held) }()

	for {
		found, err := drainQueueOnce(ch, queue, match, &held)
		if err != nil {
			return err
		}

		if found {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func postJobs(t *testing.T, token, idem string, body []byte) apiResponse {
	t.Helper()

	if body == nil {
		body = defaultJobJSON
	}

	res, err := apiRequest(t.Context(), http.MethodPost, "/v1/jobs", token, idem, body)
	if err != nil {
		t.Fatal(err)
	}

	return res
}

func decodeJobID(t *testing.T, raw []byte) string {
	t.Helper()

	var created map[string]any

	err := jsonv2.Unmarshal(raw, &created)
	if err != nil {
		t.Fatal(err)
	}

	id, ok := created["id"].(string)
	if !ok || id == "" {
		t.Fatalf("created id = %v", created["id"])
	}

	return id
}

func postAcceptedJob(t *testing.T, cfg labConfig, idem string) string {
	t.Helper()

	res := postJobs(t, cfg.APIToken, idem, nil)
	if res.status != http.StatusAccepted {
		safeLogf(t, "POST status=%d body=%s", res.status, string(res.raw))
		t.Fatalf("POST status = %d, want 202", res.status)
	}

	id := decodeJobID(t, res.raw)
	if len(id) != 24 {
		t.Fatalf("created id = %v", id)
	}

	return id
}

func newChannelPublisher(ch *amqp.Channel) *channelPublisher {
	return &channelPublisher{ch: ch}
}

func (p *channelPublisher) Publish(ctx context.Context, queue string, body []byte) error {
	waitCtx, cancel := context.WithTimeout(ctx, broker.DefaultConfirmTimeout)
	defer cancel()

	waiter, err := broker.PublishConfirmed(waitCtx, p.ch, queue, queue, amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		ContentType:  "application/json",
		Body:         body,
	})
	if err != nil {
		return err
	}

	acked, err := waiter.WaitContext(waitCtx)
	if err != nil {
		return err
	}

	if !acked {
		return broker.ErrNack
	}

	return nil
}

func (p *channelPublisher) PublishJob(ctx context.Context, queue, jobID string) error {
	body, err := broker.MarshalEnqueue(jobID)
	if err != nil {
		return err
	}

	return p.Publish(ctx, queue, body)
}

func (p *channelPublisher) PublishKnownDLQ(ctx context.Context, jobID string, cycle int, reason string) error {
	body, err := broker.MarshalKnownDLQ(jobID, cycle, reason)
	if err != nil {
		return err
	}

	return p.Publish(ctx, domain.QueueDLQ, body)
}
