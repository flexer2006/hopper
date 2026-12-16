//go:build integration

package integration_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/zap"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/httpapi"
	"github.com/flexer2006/hopper/internal/persist"
	"github.com/flexer2006/hopper/internal/query"
	"github.com/flexer2006/hopper/internal/replay"
	"github.com/flexer2006/hopper/internal/testutil"
	"github.com/flexer2006/hopper/internal/worker"
)

type mappedQueuePublisher struct {
	dlq    string
	pub    *channelPublisher
	queues map[string]string
}

type localWebhookHTTP struct {
	base   string
	client *http.Client
}

type amqpSource struct {
	deliveries <-chan amqp.Delivery
}

type amqpDeliv struct {
	d amqp.Delivery
}

type directOutbox struct {
	pub dispatch.Publisher
}

type e2eEnv struct {
	handler http.Handler

	dlqQ  string
	store *persist.Store
	ch    *amqp.Channel
}

type failCommitMongoStore struct {
	*persist.Store
}

type ackMemDelivery struct {
	body  []byte
	acked bool
}

type handlerResp struct {
	body   []byte
	status int
}

func (m *mappedQueuePublisher) PublishJob(ctx context.Context, queue, jobID string) error {
	target, ok := m.queues[queue]
	if !ok {
		return fmt.Errorf("unmapped test queue %q", queue)
	}

	body, err := broker.MarshalEnqueue(jobID)
	if err != nil {
		return err
	}

	return m.pub.Publish(ctx, target, body)
}

func (m *mappedQueuePublisher) PublishKnownDLQ(ctx context.Context, jobID string, cycle int, reason string) error {
	body, err := broker.MarshalKnownDLQ(jobID, cycle, reason)
	if err != nil {
		return err
	}

	return m.pub.Publish(ctx, m.dlq, body)
}

func (h *localWebhookHTTP) Post(ctx context.Context, req deliver.HTTPRequest) (deliver.HTTPResult, error) {
	parsed, err := url.Parse(req.Target)
	if err != nil {
		return deliver.HTTPResult{}, err
	}

	httpReq, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		h.base+parsed.Path,
		bytes.NewReader(req.Payload),
	)
	if err != nil {
		return deliver.HTTPResult{}, err
	}

	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Idempotency-Key", domain.OutboundIdempotencyKey(req.JobID, req.Cycle, req.Attempt))

	resp, err := h.client.Do(httpReq)
	if err != nil {
		return deliver.HTTPResult{}, err
	}

	_, copyErr := io.Copy(io.Discard, resp.Body)
	closeErr := resp.Body.Close()
	if copyErr != nil {
		return deliver.HTTPResult{}, copyErr
	}

	if closeErr != nil {
		return deliver.HTTPResult{}, closeErr
	}

	return deliver.HTTPResult{StatusCode: resp.StatusCode}, nil
}

func (s *amqpSource) Next(ctx context.Context) (worker.Delivery, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case d, ok := <-s.deliveries:
		if !ok {
			return nil, errors.New("deliveries closed")
		}

		return &amqpDeliv{d: d}, nil
	}
}

func (a *amqpDeliv) Body() []byte { return a.d.Body }

func (a *amqpDeliv) Ack() error { return broker.Ack(&a.d) }

func (a *amqpDeliv) Nack(requeue bool) error {
	if requeue {
		return broker.NackRequeue(&a.d)
	}

	return broker.NackDrop(&a.d)
}

func (o *directOutbox) Publish(ctx context.Context, in dispatch.Intent) error {
	if in.Kind == dispatch.IntentDLQ {
		return o.pub.PublishKnownDLQ(ctx, in.ID, in.Cycle, in.Reason)
	}

	return o.pub.PublishJob(ctx, in.Queue, in.ID)
}

func (failCommitMongoStore) CommitOutcome(_ context.Context, _ deliver.OutcomeIn) (dispatch.Intent, error) {
	return dispatch.Intent{}, errors.New("simulated crash before mongo outcome commit")
}

func (d *ackMemDelivery) Body() []byte      { return d.body }
func (d *ackMemDelivery) Ack() error        { d.acked = true; return nil }
func (d *ackMemDelivery) Nack(_ bool) error { return nil }

func logCloseErr(t *testing.T, label string, err error) {
	t.Helper()

	if err != nil {
		t.Logf("cleanup %s: %v", label, err)
	}
}

func setupE2E(t *testing.T, targetHandler http.Handler) *e2eEnv {
	t.Helper()

	cfg := requireCompose(t)
	baseCtx := context.WithoutCancel(t.Context())

	suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	coll := "jobs_int_e2e_" + suffix
	store := openLeaseStore(t, cfg, coll, 10*time.Second)

	conn, pubCh := openAMQP(t, cfg)
	subCh, err := conn.Channel()
	if err != nil {
		logCloseErr(t, "pubCh", pubCh.Close())
		logCloseErr(t, "conn", conn.Close())
		logCloseErr(t, "store", store.Close(baseCtx))
		t.Fatal(err)
	}

	if err = subCh.Qos(1, 0, false); err != nil {
		t.Fatal(err)
	}

	mainQ := "int.e2e." + suffix + ".jobs"
	delayQ := "int.e2e." + suffix + ".delay.1s"
	dlqQ := "int.e2e." + suffix + ".dlq"

	declareQueue := func(name string, args amqp.Table) error {
		if errEx := pubCh.ExchangeDeclare(name, amqp.ExchangeDirect, true, false, false, false, nil); errEx != nil {
			return errEx
		}
		if _, errQu := pubCh.QueueDeclare(name, true, false, false, false, args); errQu != nil {
			return errQu
		}
		return pubCh.QueueBind(name, name, name, false, nil)
	}

	if err = declareQueue(mainQ, nil); err != nil {
		t.Fatal(err)
	}

	if err = declareQueue(delayQ, amqp.Table{
		"x-message-ttl":             int32(1000),
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": mainQ,
	}); err != nil {
		t.Fatal(err)
	}

	if err = declareQueue(dlqQ, nil); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(targetHandler)
	httpClient := &http.Client{Timeout: 5 * time.Second}

	pub := &mappedQueuePublisher{
		pub:    newChannelPublisher(pubCh),
		queues: map[string]string{domain.QueueJobs: mainQ, "jobs.delay.1s": delayQ},
		dlq:    dlqQ,
	}

	relay := dispatch.NewRelay(store, pub, dispatch.Config{
		Interval: 500 * time.Millisecond,
		Healing:  30 * time.Second,
		Limit:    8,
	}, zap.NewNop())

	stopRelay := relay.Start(baseCtx)

	deliveries, err := subCh.Consume(mainQ, "int-worker-"+suffix, false, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}

	wkr := worker.New(
		store,
		&localWebhookHTTP{base: srv.URL, client: httpClient},
		&directOutbox{pub: pub},
		nil,
		zap.NewNop(),
		worker.Config{
			ParseEnqueue: broker.ParseEnqueue,
			WorkerID:     "int-e2e-worker",
		},
	)

	wCtx, wCancel := context.WithCancel(baseCtx)
	wDone := make(chan error, 1)

	go func() {
		wDone <- wkr.Run(wCtx, &amqpSource{deliveries: deliveries})
	}()

	t.Cleanup(func() {
		wCancel()
		logCloseErr(t, "worker", <-wDone)
		logCloseErr(t, "relay", stopRelay(baseCtx))
		srv.Close()
		httpClient.CloseIdleConnections()

		for _, q := range [...]string{mainQ, delayQ, dlqQ} {
			_, delErr := pubCh.QueueDelete(q, false, false, false)
			logCloseErr(t, "queue "+q, delErr)
		}

		logCloseErr(t, "subCh", subCh.Close())
		logCloseErr(t, "pubCh", pubCh.Close())
		logCloseErr(t, "conn", conn.Close())
		logCloseErr(t, "store", store.Close(baseCtx))
	})

	handler := httpapi.New(httpapi.Options{
		Enqueue:        enqueue.NewService(store, relay),
		Query:          query.NewService(store),
		Replay:         replay.NewService(store, relay),
		Token:          testutil.ValidToken(),
		RateLimitRPM:   1000,
		RateLimitBurst: 100,
	})

	return &e2eEnv{
		handler: handler,
		store:   store,
		ch:      pubCh,
		dlqQ:    dlqQ,
	}
}

func doHandlerReq(t *testing.T, h http.Handler, method, path, idem string, body []byte) handlerResp {
	t.Helper()

	var reader io.Reader = http.NoBody
	if body != nil {
		reader = bytes.NewReader(body)
	}

	req := httptest.NewRequestWithContext(t.Context(), method, path, reader)
	req.Header.Set("Authorization", "Bearer "+testutil.ValidToken())
	req.Header.Set("Content-Type", "application/json")
	if idem != "" {
		req.Header.Set("Idempotency-Key", idem)
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	res := rec.Result()
	raw, readErr := io.ReadAll(res.Body)
	closeErr := res.Body.Close()
	if readErr != nil {
		t.Fatal(readErr)
	}

	if closeErr != nil {
		t.Fatal(closeErr)
	}

	return handlerResp{status: res.StatusCode, body: raw}
}

func waitJobStatus(t *testing.T, h http.Handler, id, want string) map[string]any {
	t.Helper()

	deadline := time.Now().Add(15 * time.Second)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for time.Now().Before(deadline) {
		res := doHandlerReq(t, h, http.MethodGet, "/v1/jobs/"+id, "", nil)
		if res.status == http.StatusOK {
			var doc map[string]any
			if err := jsonv2.Unmarshal(res.body, &doc); err == nil && doc["status"] == want {
				return doc
			}
		}

		select {
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		case <-ticker.C:
		}
	}

	res := doHandlerReq(t, h, http.MethodGet, "/v1/jobs/"+id, "", nil)
	t.Fatalf("job %s did not reach %q in time; last GET=%s", id, want, res.body)

	return nil
}

func TestLiveE2EUC02SuccessAndAttemptsATGET01(t *testing.T) {
	t.Parallel()

	var (
		mu   sync.Mutex
		keys []string
	)

	env := setupE2E(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))

	payload := []byte(`{"type":"http_post","target":"https://example.invalid/hook","payload":{"n":1},"max_attempts":3}`)
	res := doHandlerReq(t, env.handler, http.MethodPost, "/v1/jobs", "e2e-uc02-"+t.Name(), payload)
	if res.status != http.StatusAccepted {
		t.Fatalf("POST status=%d body=%s", res.status, res.body)
	}

	id := decodeJobID(t, res.body)
	job := waitJobStatus(t, env.handler, id, string(domain.StatusSucceeded))

	attempts, ok := job["attempts"].([]any)
	if !ok || len(attempts) != 1 {
		t.Fatalf("GET attempts = %v, want len 1 (AT-GET-01)", job["attempts"])
	}

	mu.Lock()
	gotKeys := append([]string(nil), keys...)
	mu.Unlock()

	wantKey := "hopper/" + id + "/0/1"
	if len(gotKeys) != 1 || gotKeys[0] != wantKey {
		t.Fatalf("outbound keys = %v, want [%s]", gotKeys, wantKey)
	}
}

func TestLiveE2EUC03RetryViaDelayBucketTTL(t *testing.T) {
	t.Parallel()

	var (
		mu   sync.Mutex
		keys []string
	)

	env := setupE2E(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		attempt := len(keys)
		mu.Unlock()

		if attempt == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)

			return
		}

		w.WriteHeader(http.StatusOK)
	}))

	payload := []byte(`{"type":"http_post","target":"https://example.invalid/hook","payload":{"n":2},"max_attempts":3}`)
	res := doHandlerReq(t, env.handler, http.MethodPost, "/v1/jobs", "e2e-uc03-"+t.Name(), payload)
	if res.status != http.StatusAccepted {
		t.Fatalf("POST status=%d body=%s", res.status, res.body)
	}

	id := decodeJobID(t, res.body)
	job := waitJobStatus(t, env.handler, id, string(domain.StatusSucceeded))

	attempts, ok := job["attempts"].([]any)
	if !ok || len(attempts) != 2 {
		t.Fatalf("GET attempts = %v, want len 2 (UC-03)", job["attempts"])
	}

	mu.Lock()
	gotKeys := append([]string(nil), keys...)
	mu.Unlock()

	if len(gotKeys) != 2 || gotKeys[0] != "hopper/"+id+"/0/1" || gotKeys[1] != "hopper/"+id+"/0/2" {
		t.Fatalf("outbound keys = %v", gotKeys)
	}
}

func TestLiveE2EUC04Terminal404DLQAndUC05Replay(t *testing.T) {
	t.Parallel()

	var (
		mu    sync.Mutex
		calls int
	)

	env := setupE2E(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		calls++
		cur := calls
		mu.Unlock()

		if cur == 1 {
			w.WriteHeader(http.StatusNotFound)

			return
		}

		w.WriteHeader(http.StatusOK)
	}))

	payload := []byte(`{"type":"http_post","target":"https://example.invalid/hook","payload":{"n":3},"max_attempts":5}`)
	res := doHandlerReq(t, env.handler, http.MethodPost, "/v1/jobs", "e2e-uc04-"+t.Name(), payload)
	if res.status != http.StatusAccepted {
		t.Fatalf("POST status=%d body=%s", res.status, res.body)
	}

	id := decodeJobID(t, res.body)
	_ = waitJobStatus(t, env.handler, id, string(domain.StatusDead))

	dlqCtx, dlqCancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer dlqCancel()

	err := drainGetMatch(dlqCtx, env.ch, env.dlqQ, func(msg amqp.Delivery) bool {
		parsed, parseErr := broker.ParseDLQ(msg.Body)

		return parseErr == nil &&
			parsed.JobID == id &&
			parsed.Reason == string(domain.ClassTerminalHTTP) &&
			parsed.Cycle != nil && *parsed.Cycle == 0
	})
	if err != nil {
		t.Fatalf("KnownJobTerminal DLQ message missing: %v", err)
	}

	listRes := doHandlerReq(t, env.handler, http.MethodGet, "/v1/jobs?status=dead", "", nil)
	if listRes.status != http.StatusOK || !strings.Contains(string(listRes.body), id) {
		t.Fatalf("GET /v1/jobs?status=dead status=%d body=%s", listRes.status, listRes.body)
	}

	repRes := doHandlerReq(t, env.handler, http.MethodPost, "/v1/jobs/"+id+"/replay", "", nil)
	if repRes.status != http.StatusAccepted {
		t.Fatalf("POST replay status=%d body=%s", repRes.status, repRes.body)
	}

	job := waitJobStatus(t, env.handler, id, string(domain.StatusSucceeded))
	replays, ok := job["replay_history"].([]any)
	if !ok || len(replays) != 1 {
		t.Fatalf("replay_history = %v, want len 1 (UC-05)", job["replay_history"])
	}
}

func TestLiveATIDEM07MongoCrashRecoverySameOutboundKey(t *testing.T) {
	t.Parallel()

	cfg := requireCompose(t)

	coll := fmt.Sprintf("jobs_int_idem07_%d", time.Now().UnixNano())
	store := openLeaseStore(t, cfg, coll, 200*time.Millisecond)
	defer func() {
		logCloseErr(t, "store", store.Close(context.WithoutCancel(t.Context())))
	}()

	jobID := randomJobID(t)
	insertLeaseJob(t, store, jobID)

	var (
		mu   sync.Mutex
		keys []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()

	httpAdapter := &localWebhookHTTP{base: srv.URL, client: client}

	body, err := broker.MarshalEnqueue(jobID)
	if err != nil {
		t.Fatal(err)
	}

	w1 := worker.New(failCommitMongoStore{Store: store}, httpAdapter, nil, nil, zap.NewNop(), worker.Config{
		ParseEnqueue: broker.ParseEnqueue,
		WorkerID:     "int-crash-w1",
	})

	d1 := &ackMemDelivery{body: body}
	if err = w1.Process(t.Context(), d1); err == nil {
		t.Fatal("expected error, got nil")
	}
	if d1.acked {
		t.Fatalf("expected crash before commit, err=%v acked=%v", err, d1.acked)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	if _, err = waitExpiredLeases(ctx, store, jobID); err != nil {
		t.Fatal(err)
	}

	ok, err := store.RecoverExpiredLease(t.Context(), jobID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatalf("RecoverExpiredLease ok=%v err=%v", ok, err)
	}

	w2 := worker.New(store, httpAdapter, nil, nil, zap.NewNop(), worker.Config{
		ParseEnqueue: broker.ParseEnqueue,
		WorkerID:     "int-crash-w2",
	})

	d2 := &ackMemDelivery{body: body}
	if err = w2.Process(t.Context(), d2); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !d2.acked {
		t.Fatalf("recovery Process() err=%v acked=%v", err, d2.acked)
	}

	mu.Lock()
	gotKeys := append([]string(nil), keys...)
	mu.Unlock()

	want := "hopper/" + jobID + "/0/1"
	if len(gotKeys) != 2 || gotKeys[0] != want || gotKeys[1] != want {
		t.Fatalf("outbound keys = %v, want [%s %s] (AT-IDEM-07)", gotKeys, want, want)
	}

	got, err := store.Get(t.Context(), jobID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Status != domain.StatusSucceeded {
		t.Fatalf("final job = %+v err=%v", got, err)
	}
}
