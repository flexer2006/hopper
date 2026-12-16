package httpapi_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/httpapi"
	"github.com/flexer2006/hopper/internal/query"
	"github.com/flexer2006/hopper/internal/replay"
	"github.com/flexer2006/hopper/internal/testutil"
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
)

func BenchmarkCreateJob(b *testing.B) {
	clk := testutil.NewFrozenClock(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))

	st := persistmem.New(clk.Now, 30*time.Second)
	broker := new(recBroker)

	rel := dispatch.NewRelay(st, broker, dispatch.Config{
		Interval: time.Hour,
		Healing:  30 * time.Second,
		Limit:    8,
	}, nil)
	handler := httpapi.New(httpapi.Options{
		Now:             clk.Now,
		Enqueue:         enqueue.NewService(st, rel),
		Query:           query.NewService(st),
		Replay:          replay.NewService(st, rel),
		Token:           testutil.ValidToken(),
		MaxRequestBytes: 1 << 20,
		MaxPayloadBytes: 1 << 18,
		RateLimitRPM:    10_000_000,
		RateLimitBurst:  10_000_000,
	})
	body := `{"type":"http_post","target":"https://example.invalid/webhook","payload":{"pad":"` +
		strings.Repeat("a", 400) + `"},"max_attempts":1}`
	token := testutil.ValidToken()
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		i++
		req := httptest.NewRequestWithContext(
			b.Context(),
			http.MethodPost,
			"/v1/jobs",
			strings.NewReader(body),
		)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Idempotency-Key", fmt.Sprintf("bench-%d", i))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		res := rec.Result()
		_, err := io.Copy(io.Discard, res.Body)
		closeErr := res.Body.Close()
		if err != nil {
			b.Fatal(err)
		}
		if closeErr != nil {
			b.Fatal(closeErr)
		}
		if res.StatusCode != http.StatusAccepted {
			b.Fatalf("status = %d", res.StatusCode)
		}
	}
}
