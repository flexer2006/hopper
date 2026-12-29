//go:build integration

package integration_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

var publicDenylist = [...]string{
	"fence_token",
	"fence",
	"claim_expires_at",
	"dispatch",
	"producer_idempotency_key",
	"producer_key",
	"request_hash",
	"delivery_starts",
	"not_before",
}

func TestLiveATUC1101Healthz(t *testing.T) {
	_ = requireCompose(t)

	res, err := apiRequest(t.Context(), http.MethodGet, healthzPath, "", "", nil)
	if err != nil {
		t.Fatal(err)
	}

	if res.status != http.StatusOK {
		safeLogf(t, "healthz status=%d body=%s", res.status, string(res.raw))
		t.Fatalf("healthz status = %d, want 200", res.status)
	}

	var body map[string]any

	err = jsonv2.Unmarshal(res.raw, &body)
	if err != nil {
		t.Fatal(err)
	}

	if body["status"] != "ok" {
		t.Fatalf("status = %v", body["status"])
	}

	checks, ok := body["checks"].(map[string]any)
	if !ok || checks["mongo"] != "up" || checks["amqp"] != "up" {
		t.Fatalf("checks = %v", body["checks"])
	}
}

func TestLiveATUC0101PostJob(t *testing.T) {
	cfg := requireCompose(t)

	idem := fmt.Sprintf("int-uc01-%d", time.Now().UnixNano())
	id := postAcceptedJob(t, cfg, idem)
	assertPublicJobShape(t, cfg, id)
}

func TestLiveATGET01PublicShape(t *testing.T) {
	cfg := requireCompose(t)

	idem := fmt.Sprintf("int-get-%d", time.Now().UnixNano())
	id := postAcceptedJob(t, cfg, idem)
	job := assertPublicJobShape(t, cfg, id)

	for _, reqField := range [...]string{
		"status", "type", "payload", "attempts", "cycle",
		"attempts_done", "max_attempts", "created_at", "updated_at",
	} {
		if _, exists := job[reqField]; !exists {
			t.Fatalf("public GET missing required field %q", reqField)
		}
	}
}

func TestLiveATIDEM04SameKeySameID(t *testing.T) {
	cfg := requireCompose(t)

	idem := fmt.Sprintf("int-idem4-%d", time.Now().UnixNano())
	res1 := postJobs(t, cfg.APIToken, idem, nil)
	if res1.status != http.StatusAccepted && res1.status != http.StatusServiceUnavailable {
		safeLogf(t, "first POST status=%d body=%s", res1.status, string(res1.raw))
		t.Fatalf("first status = %d", res1.status)
	}

	firstID := decodeJobID(t, res1.raw)

	res2 := postJobs(t, cfg.APIToken, idem, nil)
	if res2.status != http.StatusAccepted && res2.status != http.StatusServiceUnavailable {
		safeLogf(t, "second POST status=%d body=%s", res2.status, string(res2.raw))
		t.Fatalf("second status = %d", res2.status)
	}

	secondID := decodeJobID(t, res2.raw)
	if secondID != firstID {
		t.Fatalf("ids differ: first=%q second=%q", firstID, secondID)
	}
}

func TestLiveATIDEM06ConcurrentDuplicateKey(t *testing.T) {
	cfg := requireCompose(t)

	idem := fmt.Sprintf("int-idem6-%d", time.Now().UnixNano())
	const workers = 8

	var wg sync.WaitGroup

	statuses := make([]int, workers)
	ids := make([]string, workers)

	for i := range workers {
		wg.Go(func() {
			res := postJobs(t, cfg.APIToken, idem, nil)
			statuses[i] = res.status
			if res.status == http.StatusAccepted || res.status == http.StatusServiceUnavailable {
				ids[i] = decodeJobID(t, res.raw)
			}
		})
	}

	wg.Wait()

	for i := range workers {
		if statuses[i] != http.StatusAccepted || ids[i] == "" || ids[i] != ids[0] {
			t.Fatalf("worker %d status=%d id=%q want 202/%q (AT-IDEM-06)", i, statuses[i], ids[i], ids[0])
		}
	}
}

func TestLiveATIDEM05SameKeyDifferentPayload(t *testing.T) {
	cfg := requireCompose(t)

	idem := fmt.Sprintf("int-idem5-%d", time.Now().UnixNano())
	firstBody := []byte(`{"type":"http_post","target":"https://example.com/","payload":{"n":1},"max_attempts":1}`)
	secondBody := []byte(`{"type":"http_post","target":"https://example.com/","payload":{"n":2},"max_attempts":1}`)

	first := postJobs(t, cfg.APIToken, idem, firstBody)
	if first.status != http.StatusAccepted {
		t.Fatalf("first status = %d", first.status)
	}

	second := postJobs(t, cfg.APIToken, idem, secondBody)
	if second.status != http.StatusConflict {
		safeLogf(t, "conflict POST status=%d body=%s", second.status, string(second.raw))
		t.Fatalf("status = %d, want 409", second.status)
	}
}

func TestLiveATUC0502ReplayNonDead409(t *testing.T) {
	cfg := requireCompose(t)

	idem := fmt.Sprintf("int-replay-%d", time.Now().UnixNano())
	id := postAcceptedJob(t, cfg, idem)

	replay, err := apiRequest(
		t.Context(),
		http.MethodPost,
		"/v1/jobs/"+id+"/replay",
		cfg.APIToken,
		"",
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}

	if replay.status != http.StatusConflict {
		safeLogf(t, "replay status=%d body=%s", replay.status, string(replay.raw))
		t.Fatalf("replay status = %d, want 409 for non-dead job", replay.status)
	}
}

func TestLiveATLIST01DeadList(t *testing.T) {
	cfg := requireCompose(t)

	bad, err := apiRequest(t.Context(), http.MethodGet, "/v1/jobs?status=queued", cfg.APIToken, "", nil)
	if err != nil {
		t.Fatal(err)
	}

	if bad.status != http.StatusBadRequest {
		safeLogf(t, "list queued status=%d body=%s", bad.status, string(bad.raw))
		t.Fatalf("status = %d, want 400", bad.status)
	}

	res, err := apiRequest(t.Context(), http.MethodGet, "/v1/jobs?status=dead", cfg.APIToken, "", nil)
	if err != nil {
		t.Fatal(err)
	}

	if res.status != http.StatusOK {
		safeLogf(t, "list dead status=%d body=%s", res.status, string(res.raw))
		t.Fatalf("status = %d, want 200", res.status)
	}

	var body struct {
		Items []map[string]any `json:"items"`
	}

	err = jsonv2.Unmarshal(res.raw, &body)
	if err != nil {
		t.Fatal(err)
	}

	if len(body.Items) > 50 {
		t.Fatalf("list len = %d, want ≤50", len(body.Items))
	}

	var prev time.Time

	for i, item := range body.Items {
		if item["status"] != "dead" {
			t.Fatalf("items[%d].status = %v", i, item["status"])
		}

		for _, key := range publicDenylist {
			if _, exists := item[key]; exists {
				t.Fatalf("list item leaked %q", key)
			}
		}

		if _, exists := item["payload"]; exists {
			t.Fatal("list item leaked payload")
		}

		stamp, ok := item["updated_at"].(string)
		if !ok {
			t.Fatalf("items[%d] missing updated_at", i)
		}

		parsed, parseErr := time.Parse(time.RFC3339Nano, stamp)
		if parseErr != nil {
			parsed, parseErr = time.Parse(time.RFC3339, stamp)
		}

		if parseErr != nil {
			t.Fatalf("updated_at = %q: %v", stamp, parseErr)
		}

		if i > 0 && parsed.After(prev) {
			t.Fatalf("list not desc: %s after %s", parsed, prev)
		}

		prev = parsed
	}
}

func assertPublicJobShape(t *testing.T, cfg labConfig, id string) map[string]any {
	t.Helper()

	res, err := apiRequest(t.Context(), http.MethodGet, "/v1/jobs/"+id, cfg.APIToken, "", nil)
	if err != nil {
		t.Fatal(err)
	}

	if res.status != http.StatusOK {
		safeLogf(t, "GET status=%d body=%s", res.status, string(res.raw))
		t.Fatalf("GET status = %d", res.status)
	}

	var job map[string]any

	err = jsonv2.Unmarshal(res.raw, &job)
	if err != nil {
		t.Fatal(err)
	}

	for _, key := range publicDenylist {
		if _, exists := job[key]; exists {
			t.Fatalf("public GET must omit %q", key)
		}
	}

	if job["id"] != id {
		t.Fatalf("id = %v, want %s", job["id"], id)
	}

	target, ok := job["target"].(string)
	if !ok || !strings.HasPrefix(target, "https://") {
		t.Fatalf("target = %v", job["target"])
	}

	return job
}

func TestLiveATRELAY01PendingPublished(t *testing.T) {
	cfg := requireCompose(t)

	store := openLeaseStore(t, cfg, cfg.Collection, 5*time.Second)
	defer store.Close(t.Context())

	idem := fmt.Sprintf("int-relay01-%d", time.Now().UnixNano())
	id := postAcceptedJob(t, cfg, idem)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	err := waitNotPending(ctx, store, id)
	if err != nil {
		t.Fatal(err)
	}
}
