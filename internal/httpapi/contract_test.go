package httpapi_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"gopkg.in/yaml.v2"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/httpapi"
	"github.com/flexer2006/hopper/internal/query"
	"github.com/flexer2006/hopper/internal/replay"
	"github.com/flexer2006/hopper/internal/testutil"
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
)

type failingContractStore struct {
	err error
}

var publicJobSecrets = [...]string{
	"fence_token",
	"fence",
	"claim_expires_at",
	"dispatch",
	"producer_idempotency_key",
	"producer_key",
	"request_hash",
	"delivery_starts",
	"not_before",
	"claimed_by",
	"dispatch_history",
	"replay_count",
}

func loadYAML(t *testing.T, path string) map[string]any {
	t.Helper()

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	var doc any

	err = yaml.Unmarshal(raw, &doc)
	if err != nil {
		t.Fatalf("yaml %s: %v", path, err)
	}

	return asMap(t, doc)
}

func loadJSONMap(t *testing.T, path string) map[string]any {
	t.Helper()

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	var doc map[string]any

	err = jsonv2.Unmarshal(raw, &doc)
	if err != nil {
		t.Fatalf("json %s: %v", path, err)
	}

	return doc
}

func asMap(t *testing.T, v any) map[string]any {
	t.Helper()

	switch m := v.(type) {
	case map[string]any:
		return m

	case map[any]any:
		out := make(map[string]any, len(m))
		for key, val := range m {
			ks, ok := key.(string)
			if !ok {
				t.Fatalf("non-string map key %T %v", key, key)
			}

			out[ks] = val
		}

		return out

	default:
		t.Fatalf("want map, got %T", v)

		return nil
	}
}

func child(t *testing.T, m map[string]any, key string) map[string]any {
	t.Helper()

	v, ok := m[key]
	if !ok {
		t.Fatalf("missing key %q (have %v)", key, testutil.MapKeys(m))
	}

	return asMap(t, v)
}

func resolveLocalRef(t *testing.T, doc map[string]any, ref string) map[string]any {
	t.Helper()

	const prefix = "#/components/"
	if !strings.HasPrefix(ref, prefix) {
		t.Fatalf("unsupported $ref %s", ref)
	}

	parts := strings.Split(strings.TrimPrefix(ref, prefix), "/")
	cur := child(t, doc, "components")

	for _, part := range parts {
		cur = child(t, cur, part)
	}

	return cur
}

func strSlice(t *testing.T, v any) []string {
	t.Helper()

	switch items := v.(type) {
	case []any:
		out := make([]string, 0, len(items))
		for _, item := range items {
			s, ok := item.(string)
			if !ok {
				t.Fatalf("want string, got %T", item)
			}

			out = append(out, s)
		}

		return out

	case []string:
		return items

	default:
		t.Fatalf("want string slice, got %T", v)

		return nil
	}
}

func TestOpenAPIStructuralATCONTRACT01(t *testing.T) {
	t.Parallel()

	doc := loadYAML(t, testutil.APIFile(t, "openapi.yaml"))

	paths := child(t, doc, "paths")
	wantOps := map[string][]string{
		"/healthz":             {http.MethodGet},
		"/v1/jobs":             {http.MethodGet, http.MethodPost},
		"/v1/jobs/{id}":        {http.MethodGet},
		"/v1/jobs/{id}/replay": {http.MethodPost},
	}

	for path, methods := range wantOps {
		item := child(t, paths, path)
		for _, method := range methods {
			if _, ok := item[strings.ToLower(method)]; !ok {
				t.Errorf("%s %s missing in OpenAPI", method, path)
			}
		}
	}

	sec := doc["security"]
	secList, ok := sec.([]any)
	if !ok || len(secList) != 1 {
		t.Fatalf("document security = %v, want one bearerAuth requirement", sec)
	}

	req := asMap(t, secList[0])
	if _, ok = req["bearerAuth"]; !ok {
		t.Fatalf("document security = %v, want bearerAuth", req)
	}

	health := child(t, child(t, paths, "/healthz"), "get")
	if _, exists := health["security"]; !exists {
		t.Fatal("/healthz must override security to empty")
	}

	if len(strSlice(t, health["security"])) != 0 {
		t.Fatalf("/healthz security = %v, want []", health["security"])
	}

	for _, op := range [...]map[string]any{
		child(t, child(t, paths, "/v1/jobs"), "post"),
		child(t, child(t, paths, "/v1/jobs"), "get"),
		child(t, child(t, paths, "/v1/jobs/{id}"), "get"),
		child(t, child(t, paths, "/v1/jobs/{id}/replay"), "post"),
	} {
		if raw, exists := op["security"]; exists && len(strSlice(t, raw)) == 0 {
			t.Fatal("protected /v1 operation must not set security: []")
		}
	}

	bearer := child(t, child(t, child(t, doc, "components"), "securitySchemes"), "bearerAuth")
	if bearer["type"] != "http" || bearer["scheme"] != "bearer" {
		t.Fatalf("bearerAuth = %v", bearer)
	}

	postJobs := child(t, child(t, paths, "/v1/jobs"), "post")
	params := postJobs["parameters"]
	paramList, ok := params.([]any)
	if !ok || len(paramList) == 0 {
		t.Fatal("POST /v1/jobs missing parameters")
	}

	foundKey := false
	for _, raw := range paramList {
		item := asMap(t, raw)
		if ref, hasRef := item["$ref"].(string); hasRef {
			resolved := resolveLocalRef(t, doc, ref)
			if resolved["name"] == "Idempotency-Key" && resolved["required"] == true {
				foundKey = true

				break
			}

			continue
		}

		if item["name"] == "Idempotency-Key" && item["required"] == true {
			foundKey = true

			break
		}
	}

	if !foundKey {
		t.Fatal("POST /v1/jobs must require Idempotency-Key")
	}

	errSchema := child(t, child(t, child(t, doc, "components"), "schemas"), "ErrorResponse")
	if errSchema["additionalProperties"] != false {
		t.Fatal("ErrorResponse must set additionalProperties false")
	}

	required := strSlice(t, errSchema["required"])
	if strings.Join(required, ",") != "error,code" {
		t.Fatalf("ErrorResponse.required = %v", required)
	}

	props := child(t, errSchema, "properties")
	for _, rfc := range [...]string{"type", "title", "status"} {
		if _, exists := props[rfc]; exists {
			t.Errorf("ErrorResponse must not declare RFC 7807 field %s", rfc)
		}
	}

	schemaFile := loadJSONMap(t, testutil.APIFile(t, "contracts", "error-response.schema.json"))
	openCodes := strSlice(t, child(t, props, "code")["enum"])
	fileCodes := strSlice(t, child(t, child(t, schemaFile, "properties"), "code")["enum"])

	slices.Sort(openCodes)
	slices.Sort(fileCodes)

	if !slices.Equal(openCodes, fileCodes) {
		t.Fatalf("ErrorResponse enum drift OpenAPI=%v schema=%v", openCodes, fileCodes)
	}

	fx := newFixture(t)
	routes, ok := fx.h.(chi.Routes)
	if !ok {
		t.Fatalf("handler %T does not implement chi.Routes", fx.h)
	}

	seen := make(map[string]bool)
	err := chi.Walk(routes, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		seen[method+" "+strings.TrimSuffix(route, "/")] = true

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	wantWalk := [...]string{
		http.MethodGet + " /healthz",
		http.MethodPost + " /v1/jobs",
		http.MethodGet + " /v1/jobs",
		http.MethodGet + " /v1/jobs/{id}",
		http.MethodPost + " /v1/jobs/{id}/replay",
	}
	for _, key := range wantWalk {
		if !seen[key] {
			t.Errorf("chi mux missing %s (have %v)", key, seen)
		}
	}
}

func TestPublicJobOmitsInternalsATCONTRACT03(t *testing.T) {
	t.Parallel()

	doc := loadYAML(t, testutil.APIFile(t, "openapi.yaml"))
	job := child(t, child(t, child(t, doc, "components"), "schemas"), "Job")
	props := child(t, job, "properties")

	for _, name := range publicJobSecrets {
		if _, exists := props[name]; exists {
			t.Errorf("OpenAPI Job must not expose %s", name)
		}
	}

	mongo := loadJSONMap(t, testutil.APIFile(t, "contracts", "job-document.schema.json"))
	mongoProps := child(t, mongo, "properties")
	for _, name := range [...]string{
		"dispatch", "producer_idempotency_key", "request_hash", "delivery_starts",
		"not_before", "dispatch_history", "claimed_by", "replay_count",
	} {
		if _, exists := mongoProps[name]; !exists {
			t.Errorf("job-document.schema.json lost internal field %s (denylist would be vacuous)", name)
		}
	}

	fx := newFixture(t)
	created := doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, createJSON)
	var id idBody

	err := jsonv2.UnmarshalRead(created.Body, &id)
	closeBody(t, created)
	if err != nil {
		t.Fatal(err)
	}

	got := doReq(t, fx.h, http.MethodGet, "/v1/jobs/"+id.ID, testutil.ValidToken(), "", "")
	defer closeBody(t, got)

	if got.StatusCode != http.StatusOK {
		t.Fatalf("GET status = %d", got.StatusCode)
	}

	raw, err := io.ReadAll(got.Body)
	if err != nil {
		t.Fatal(err)
	}

	var body map[string]any

	err = jsonv2.Unmarshal(raw, &body)
	if err != nil {
		t.Fatalf("GET json: %v", err)
	}

	for _, name := range publicJobSecrets {
		if _, exists := body[name]; exists {
			t.Errorf("GET job leaked %s: %s", name, raw)
		}
	}

	for _, name := range strSlice(t, job["required"]) {
		if _, exists := body[name]; !exists {
			t.Errorf("GET job missing OpenAPI required %s: %s", name, raw)
		}
	}
}

func (s failingContractStore) Insert(_ context.Context, _ enqueue.Record) error { return s.err }
func (s failingContractStore) ByProducerKey(_ context.Context, _ string) (enqueue.Existing, error) {
	return enqueue.Existing{}, s.err
}

func (s failingContractStore) Get(_ context.Context, _ string) (query.Job, error) {
	return query.Job{}, s.err
}

func (s failingContractStore) ListDead(_ context.Context, _ int) ([]query.Job, error) {
	return nil, s.err
}

func (s failingContractStore) Replay(_ context.Context, _ replay.Request) (replay.Result, error) {
	return replay.Result{}, s.err
}

func TestOpenAPIHandlerResponsesContract(t *testing.T) {
	t.Parallel()

	doc := loadYAML(t, testutil.APIFile(t, "openapi.yaml"))
	paths := child(t, doc, "paths")

	type responseCase struct {
		run        func(t *testing.T) *http.Response
		path       string
		method     string
		wantStatus int
	}

	deadWithAttempts := func(t *testing.T) (apiFixture, string) {
		t.Helper()

		fx := newFixture(t)
		id := createJob(t, fx, idemKey, createJSON)

		out := claimJob(t, fx, id)
		testutil.CommitPublishedRetry(t, fx.st, fx.st, id, out.FenceToken, 1, out.Cycle+2)

		fx.clk.Add(2 * time.Second)
		out = claimJob(t, fx, id)
		_, err := fx.st.CommitOutcome(t.Context(), deliver.OutcomeIn{
			Attempts: []domain.Attempt{{
				At:           fx.clk.Now(),
				Error:        "http 404",
				Outcome:      domain.OutcomeFailure,
				FailureClass: domain.ClassTerminalHTTP,
				Cycle:        0,
				Number:       2,
				DurationMS:   8,
				StatusCode:   http.StatusNotFound,
			}},
			ID:           id,
			FenceToken:   out.FenceToken,
			Queue:        domain.QueueDLQ,
			Status:       domain.StatusDead,
			AttemptsDone: 2,
			Cycle:        out.Cycle,
		})
		if err != nil {
			t.Fatal(err)
		}

		return fx, id
	}

	rateLimitedCase := func(path, method, target, key, body string) responseCase {
		return responseCase{
			path:       path,
			method:     method,
			wantStatus: http.StatusTooManyRequests,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				h := httpapi.New(httpapi.Options{Token: testutil.ValidToken(), RateLimitRPM: 1, RateLimitBurst: 1})
				closeBody(t, doReq(t, h, method, target, testutil.ValidToken(), key, body))

				return doReq(t, h, method, target, testutil.ValidToken(), key, body)
			},
		}
	}

	simpleReqCase := func(path, method, target, token string, wantStatus int) responseCase {
		return responseCase{
			path:       path,
			method:     method,
			wantStatus: wantStatus,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				fx := newFixture(t)

				return doReq(t, fx.h, method, target, token, "", "")
			},
		}
	}

	queryUnavailableCase := func(path, target string) responseCase {
		return responseCase{
			path:       path,
			method:     http.MethodGet,
			wantStatus: http.StatusServiceUnavailable,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				failStore := failingContractStore{err: errors.New("mongo read failed")}
				h := httpapi.New(httpapi.Options{
					Token: testutil.ValidToken(),
					Query: query.NewService(failStore),
				})

				return doReq(t, h, http.MethodGet, target, testutil.ValidToken(), "", "")
			},
		}
	}

	cases := [...]responseCase{
		{
			path:       "/v1/jobs",
			method:     http.MethodPost,
			wantStatus: http.StatusAccepted,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				fx := newFixture(t)

				return doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, createJSON)
			},
		},
		{
			path:       "/v1/jobs",
			method:     http.MethodPost,
			wantStatus: http.StatusBadRequest,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				fx := newFixture(t)

				return doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), "", createJSON)
			},
		},
		{
			path:       "/v1/jobs",
			method:     http.MethodPost,
			wantStatus: http.StatusUnauthorized,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				fx := newFixture(t)

				return doReq(t, fx.h, http.MethodPost, "/v1/jobs", "", idemKey, createJSON)
			},
		},
		{
			path:       "/v1/jobs",
			method:     http.MethodPost,
			wantStatus: http.StatusConflict,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				fx := newFixture(t)
				closeBody(t, doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, createJSON))

				return doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey,
					`{"type":"http_post","target":"https://example.invalid/webhook","payload":{"n":2}}`)
			},
		},
		{
			path:       "/v1/jobs",
			method:     http.MethodPost,
			wantStatus: http.StatusRequestEntityTooLarge,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				fx := newFixture(t)
				big := `{"type":"http_post","target":"https://example.invalid/webhook","payload":{"p":"` +
					strings.Repeat("x", 600) + `"}}`

				return doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, big)
			},
		},
		rateLimitedCase("/v1/jobs", http.MethodPost, "/v1/jobs", idemKey, createJSON),
		{
			path:       "/v1/jobs",
			method:     http.MethodPost,
			wantStatus: http.StatusServiceUnavailable,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				fx := newFixture(t)
				fx.pub.err = errors.New("confirm nack")

				return doReq(t, fx.h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, createJSON)
			},
		},
		{
			path:       "/v1/jobs",
			method:     http.MethodPost,
			wantStatus: http.StatusServiceUnavailable,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				failStore := failingContractStore{err: errors.New("mongo write failed")}
				h := httpapi.New(httpapi.Options{
					Token:   testutil.ValidToken(),
					Enqueue: enqueue.NewService(failStore, new(probePublisher)),
				})

				return doReq(t, h, http.MethodPost, "/v1/jobs", testutil.ValidToken(), idemKey, createJSON)
			},
		},

		{
			path:       "/v1/jobs",
			method:     http.MethodGet,
			wantStatus: http.StatusOK,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				fx, _ := deadWithAttempts(t)

				return doReq(t, fx.h, http.MethodGet, "/v1/jobs?status=dead", testutil.ValidToken(), "", "")
			},
		},
		simpleReqCase(
			"/v1/jobs",
			http.MethodGet,
			"/v1/jobs?status=queued",
			testutil.ValidToken(),
			http.StatusBadRequest,
		),
		simpleReqCase("/v1/jobs", http.MethodGet, "/v1/jobs?status=dead", "", http.StatusUnauthorized),
		rateLimitedCase("/v1/jobs", http.MethodGet, "/v1/jobs?status=dead", "", ""),
		queryUnavailableCase("/v1/jobs", "/v1/jobs?status=dead"),

		{
			path:       "/v1/jobs/{id}",
			method:     http.MethodGet,
			wantStatus: http.StatusOK,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				fx, id := deadWithAttempts(t)
				closeBody(t, doReq(t, fx.h, http.MethodPost, "/v1/jobs/"+id+"/replay", testutil.ValidToken(), "", ""))

				return doReq(t, fx.h, http.MethodGet, "/v1/jobs/"+id, testutil.ValidToken(), "", "")
			},
		},
		simpleReqCase(
			"/v1/jobs/{id}",
			http.MethodGet,
			"/v1/jobs/not-hex",
			testutil.ValidToken(),
			http.StatusBadRequest,
		),
		simpleReqCase(
			"/v1/jobs/{id}",
			http.MethodGet,
			"/v1/jobs/aaaaaaaaaaaaaaaaaaaaaaaa",
			"",
			http.StatusUnauthorized,
		),
		simpleReqCase(
			"/v1/jobs/{id}",
			http.MethodGet,
			"/v1/jobs/aaaaaaaaaaaaaaaaaaaaaaaa",
			testutil.ValidToken(),
			http.StatusNotFound,
		),
		rateLimitedCase("/v1/jobs/{id}", http.MethodGet, "/v1/jobs/aaaaaaaaaaaaaaaaaaaaaaaa", "", ""),
		queryUnavailableCase("/v1/jobs/{id}", "/v1/jobs/aaaaaaaaaaaaaaaaaaaaaaaa"),

		{
			path:       "/v1/jobs/{id}/replay",
			method:     http.MethodPost,
			wantStatus: http.StatusAccepted,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				fx, id := deadWithAttempts(t)

				return doReq(t, fx.h, http.MethodPost, "/v1/jobs/"+id+"/replay", testutil.ValidToken(), "", "")
			},
		},
		simpleReqCase(
			"/v1/jobs/{id}/replay",
			http.MethodPost,
			"/v1/jobs/not-hex/replay",
			testutil.ValidToken(),
			http.StatusBadRequest,
		),
		simpleReqCase(
			"/v1/jobs/{id}/replay",
			http.MethodPost,
			"/v1/jobs/aaaaaaaaaaaaaaaaaaaaaaaa/replay",
			"",
			http.StatusUnauthorized,
		),
		simpleReqCase(
			"/v1/jobs/{id}/replay",
			http.MethodPost,
			"/v1/jobs/aaaaaaaaaaaaaaaaaaaaaaaa/replay",
			testutil.ValidToken(),
			http.StatusNotFound,
		),
		{
			path:       "/v1/jobs/{id}/replay",
			method:     http.MethodPost,
			wantStatus: http.StatusConflict,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				fx := newFixture(t)
				id := createJob(t, fx, idemKey, createJSON)

				return doReq(t, fx.h, http.MethodPost, "/v1/jobs/"+id+"/replay", testutil.ValidToken(), "", "")
			},
		},
		rateLimitedCase("/v1/jobs/{id}/replay", http.MethodPost, "/v1/jobs/aaaaaaaaaaaaaaaaaaaaaaaa/replay", "", ""),
		{
			path:       "/v1/jobs/{id}/replay",
			method:     http.MethodPost,
			wantStatus: http.StatusServiceUnavailable,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				fx, id := deadWithAttempts(t)
				fx.pub.err = errors.New("confirm nack")

				return doReq(t, fx.h, http.MethodPost, "/v1/jobs/"+id+"/replay", testutil.ValidToken(), "", "")
			},
		},
		{
			path:       "/v1/jobs/{id}/replay",
			method:     http.MethodPost,
			wantStatus: http.StatusServiceUnavailable,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				failStore := failingContractStore{err: errors.New("mongo replay failed")}
				h := httpapi.New(httpapi.Options{
					Token:  testutil.ValidToken(),
					Replay: replay.NewService(failStore, nil),
				})

				return doReq(t, h, http.MethodPost, "/v1/jobs/aaaaaaaaaaaaaaaaaaaaaaaa/replay",
					testutil.ValidToken(), "", "")
			},
		},
		simpleReqCase("/healthz", http.MethodGet, "/healthz", "", http.StatusOK),
		{
			path:       "/healthz",
			method:     http.MethodGet,
			wantStatus: http.StatusServiceUnavailable,
			run: func(t *testing.T) *http.Response {
				t.Helper()
				h := httpapi.New(httpapi.Options{Token: testutil.ValidToken()})

				return doReq(t, h, http.MethodGet, "/healthz", "", "", "")
			},
		},
	}

	covered := make(map[string]map[string]bool)

	for _, tc := range cases {
		res := tc.run(t)
		raw, err := io.ReadAll(res.Body)
		closeBody(t, res)
		if err != nil {
			t.Fatal(err)
		}

		if res.StatusCode != tc.wantStatus {
			t.Fatalf("%s %s status=%d, want %d body=%s", tc.method, tc.path, res.StatusCode, tc.wantStatus, raw)
		}

		op := child(t, child(t, paths, tc.path), strings.ToLower(tc.method))
		responses := child(t, op, "responses")
		statusKey := strconv.Itoa(res.StatusCode)
		respSpec := child(t, responses, statusKey)
		schema := child(t, child(t, child(t, respSpec, "content"), "application/json"), "schema")

		var payload any
		if err = jsonv2.Unmarshal(raw, &payload); err != nil {
			t.Fatalf("%s %s (%s) invalid JSON %q: %v", tc.method, tc.path, statusKey, raw, err)
		}

		if err = validateOpenAPISchema(t, doc, schema, payload); err != nil {
			t.Fatalf("%s %s (%s) body=%s failed OpenAPI schema: %v", tc.method, tc.path, statusKey, raw, err)
		}

		opKey := tc.method + " " + tc.path
		if covered[opKey] == nil {
			covered[opKey] = make(map[string]bool)
		}

		covered[opKey][statusKey] = true
	}

	for pathKey, rawPath := range paths {
		pathMap := asMap(t, rawPath)
		for methodKey, rawOp := range pathMap {
			op := asMap(t, rawOp)
			responses := child(t, op, "responses")
			opKey := strings.ToUpper(methodKey) + " " + pathKey
			for statusKey := range responses {
				if !covered[opKey][statusKey] {
					t.Errorf("OpenAPI response %s %s not covered by handler contract tests", opKey, statusKey)
				}
			}
		}
	}

	_ = persistmem.New
}

func validateOpenAPISchema(t *testing.T, doc, schema map[string]any, val any) error {
	t.Helper()

	if ref, ok := schema["$ref"].(string); ok {
		return validateOpenAPISchema(t, doc, resolveLocalRef(t, doc, ref), val)
	}

	if rawOneOf, ok := schema["oneOf"]; ok {
		branches, okList := rawOneOf.([]any)
		if !okList {
			return fmt.Errorf("oneOf is %T", rawOneOf)
		}

		matches := 0

		for _, branch := range branches {
			if err := validateOpenAPISchema(t, doc, asMap(t, branch), val); err == nil {
				matches++
			}
		}

		if matches != 1 {
			return fmt.Errorf("oneOf matched %d branches, want 1", matches)
		}

		return nil
	}

	if rawAllOf, ok := schema["allOf"]; ok {
		if err := validateAllOfSchema(t, doc, rawAllOf, val); err != nil {
			return err
		}
	}

	if wantConst, hasConst := schema["const"]; hasConst && val != wantConst {
		return fmt.Errorf("got %v, want const %v", val, wantConst)
	}

	if rawEnum, hasEnum := schema["enum"]; hasEnum {
		if !slices.Contains(strSlice(t, rawEnum), fmt.Sprint(val)) {
			return fmt.Errorf("value %v not in enum %v", val, rawEnum)
		}
	}

	var typ string
	if rawTyp, hasTyp := schema["type"]; hasTyp {
		parsedTyp, ok := rawTyp.(string)
		if !ok {
			return fmt.Errorf("schema type is %T", rawTyp)
		}

		typ = parsedTyp
	}

	switch typ {
	case "object":
		return validateObjectSchema(t, doc, schema, val)
	case "array":
		return validateArraySchema(t, doc, schema, val)
	case "string":
		return validateStringSchema(schema, val)
	case "integer":
		return validateIntSchema(schema, val)
	case "":
		return nil
	default:
		return fmt.Errorf("unsupported schema type %q", typ)
	}
}

func validateAllOfSchema(t *testing.T, doc map[string]any, rawAllOf, val any) error {
	t.Helper()

	parts, okList := rawAllOf.([]any)
	if !okList {
		return fmt.Errorf("allOf is %T", rawAllOf)
	}

	for _, part := range parts {
		partMap := asMap(t, part)
		if ifRaw, hasIf := partMap["if"]; hasIf {
			if validateOpenAPISchema(t, doc, asMap(t, ifRaw), val) == nil {
				if err := validateOpenAPISchema(t, doc, asMap(t, partMap["then"]), val); err != nil {
					return err
				}
			}

			continue
		}

		if err := validateOpenAPISchema(t, doc, partMap, val); err != nil {
			return err
		}
	}

	return nil
}

func validateObjectSchema(t *testing.T, doc, schema map[string]any, val any) error {
	t.Helper()

	obj, ok := val.(map[string]any)
	if !ok {
		return fmt.Errorf("want object, got %T", val)
	}

	if reqRaw, hasReq := schema["required"]; hasReq {
		for _, field := range strSlice(t, reqRaw) {
			if _, exists := obj[field]; !exists {
				return fmt.Errorf("missing required property %q", field)
			}
		}
	}

	var props map[string]any
	if propsRaw, hasProps := schema["properties"]; hasProps {
		props = asMap(t, propsRaw)
	}

	addl, hasAddl := schema["additionalProperties"]
	for key, fieldVal := range obj {
		if propRaw, defined := props[key]; defined {
			if err := validateOpenAPISchema(t, doc, asMap(t, propRaw), fieldVal); err != nil {
				return fmt.Errorf("property %q: %w", key, err)
			}

			continue
		}

		if hasAddl {
			switch ap := addl.(type) {
			case bool:
				if !ap {
					return fmt.Errorf("unexpected property %q", key)
				}
			default:
				if err := validateOpenAPISchema(t, doc, asMap(t, ap), fieldVal); err != nil {
					return fmt.Errorf("additional property %q: %w", key, err)
				}
			}
		}
	}

	return nil
}

func validateArraySchema(t *testing.T, doc, schema map[string]any, val any) error {
	t.Helper()

	arr, ok := val.([]any)
	if !ok {
		return fmt.Errorf("want array, got %T", val)
	}

	if maxItems, okMax := schema["maxItems"].(int); okMax && len(arr) > maxItems {
		return fmt.Errorf("array len %d > maxItems %d", len(arr), maxItems)
	}

	if itemsRaw, hasItems := schema["items"]; hasItems {
		itemSchema := asMap(t, itemsRaw)
		for i, item := range arr {
			if err := validateOpenAPISchema(t, doc, itemSchema, item); err != nil {
				return fmt.Errorf("item[%d]: %w", i, err)
			}
		}
	}

	return nil
}

func validateStringSchema(schema map[string]any, val any) error {
	str, ok := val.(string)
	if !ok {
		return fmt.Errorf("want string, got %T", val)
	}

	if minLen, okMin := schema["minLength"].(int); okMin && len(str) < minLen {
		return fmt.Errorf("string %q len < %d", str, minLen)
	}

	if maxLen, okMax := schema["maxLength"].(int); okMax && len(str) > maxLen {
		return fmt.Errorf("string %q len > %d", str, maxLen)
	}

	if pat, okPat := schema["pattern"].(string); okPat {
		matched, err := regexp.MatchString(pat, str)
		if err != nil {
			return fmt.Errorf("compile pattern %q: %w", pat, err)
		}

		if !matched {
			return fmt.Errorf("string %q failed pattern %q", str, pat)
		}
	}

	if format, okFmt := schema["format"].(string); okFmt {
		switch format {
		case "date-time":
			if _, err := time.Parse(time.RFC3339Nano, str); err != nil {
				return fmt.Errorf("invalid date-time %q: %w", str, err)
			}
		case "uri":
			parsed, err := url.Parse(str)
			if err != nil {
				return fmt.Errorf("invalid uri %q: %w", str, err)
			}
			if !parsed.IsAbs() {
				return fmt.Errorf("invalid uri %q: not absolute", str)
			}
		}
	}

	return nil
}

func validateIntSchema(schema map[string]any, val any) error {
	num, ok := val.(float64)
	if !ok || num != float64(int64(num)) {
		return fmt.Errorf("want integer, got %T %v", val, val)
	}

	iv := int(num)
	if minVal, okMin := schema["minimum"].(int); okMin && iv < minVal {
		return fmt.Errorf("int %d < minimum %d", iv, minVal)
	}

	if maxVal, okMax := schema["maximum"].(int); okMax && iv > maxVal {
		return fmt.Errorf("int %d > maximum %d", iv, maxVal)
	}

	return nil
}
