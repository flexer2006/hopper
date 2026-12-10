package worker_test

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/flexer2006/hopper/internal/broker"
	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/dispatch"
	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/worker"
)

type discardOutbox struct{}

type discardAux struct{}

var (
	_ deliver.OutboxPublisher = discardOutbox{}
	_ worker.AuxiliaryDLQ     = discardAux{}
)

func (discardOutbox) Publish(_ context.Context, _ dispatch.Intent) error { return nil }

func (discardAux) PublishGhostDLQ(_ context.Context, jobID string) error {
	_, err := broker.MarshalGhostDLQ(jobID)

	return err
}

func (discardAux) PublishMalformedDLQ(_ context.Context, raw []byte) error {
	_, err := broker.MarshalMalformedDLQ(raw)

	return err
}

func numberedRecord(prefix string, seq int, payload []byte, maxAttempts int) enqueue.Record {
	return enqueue.Record{
		Payload:     payload,
		ID:          fmt.Sprintf("%024x", seq),
		Target:      testTarget,
		ProducerKey: fmt.Sprintf("%s-%d", prefix, seq),
		RequestHash: fmt.Sprintf("%064x", seq),
		Type:        domain.TypeHTTPPost,
		MaxAttempts: maxAttempts,
	}
}

func prepareWorkerBatch(
	b *testing.B,
	prefix string,
	payload []byte,
	statusCode int,
	maxAttempts int,
	size int,
) (*worker.Worker, []memDelivery) {
	b.Helper()

	clk := newClock()
	st := newStore(clk)
	deliveries := make([]memDelivery, size)

	for i := range size {
		rec := numberedRecord(prefix, i+1, payload, maxAttempts)
		mustInsertRecord(b, st, rec)
		deliveries[i] = memDelivery{body: marshalJobBody(b, rec.ID)}
	}

	wkr := newWorker(b, st, new(stubHTTP{code: statusCode}), discardAux{}, discardOutbox{}, clk, "bench")

	return wkr, deliveries
}

func benchmarkProcessBatch(b *testing.B, prefix string, statusCode, maxAttempts int) {
	b.Helper()

	const batchSize = 1024

	ctx := b.Context()
	payload := []byte(`{"n":1}`)
	wkr, deliveries := prepareWorkerBatch(b, prefix, payload, statusCode, maxAttempts, batchSize)

	b.ReportAllocs()

	idx := 0
	for b.Loop() {
		if idx == len(deliveries) {
			b.StopTimer()
			wkr, deliveries = prepareWorkerBatch(b, prefix, payload, statusCode, maxAttempts, batchSize)
			idx = 0
			b.StartTimer()
		}

		if err := wkr.Process(ctx, &deliveries[idx]); err != nil {
			b.Fatal(err)
		}
		idx++
	}
}

func BenchmarkProcessSuccess(b *testing.B) {
	benchmarkProcessBatch(b, "ok", http.StatusOK, 1)
}

func BenchmarkProcessRetryable(b *testing.B) {
	benchmarkProcessBatch(b, "retry", http.StatusServiceUnavailable, 5)
}

func BenchmarkProcessMalformed(b *testing.B) {
	clk := newClock()
	wkr := newWorker(b, newStore(clk), new(stubHTTP{code: http.StatusOK}), discardAux{}, discardOutbox{}, clk, "bench")
	ctx := b.Context()
	deliv := new(memDelivery{body: []byte(`{"job_id":"bad"}`)})

	b.ReportAllocs()

	for b.Loop() {
		if err := wkr.Process(ctx, deliv); err != nil {
			b.Fatal(err)
		}
	}
}

func TestWorkerRSSBudgetATBENCH02(t *testing.T) { //nolint:paralleltest // process-wide VmRSS; must not share the binary
	if os.Getenv("HOPPER_TEST_RSS") != "1" {
		t.Skip("HOPPER_TEST_RSS not set")
	}
	if runtime.GOOS != "linux" {
		t.Skip("VmRSS check requires Linux /proc/self/status")
	}

	const (
		workerMemLimitKiB = 256 * 1024
		rssBudgetPercent  = 80
		maxRSSBudgetKiB   = workerMemLimitKiB * rssBudgetPercent / 100
		totalJobs         = 10_000
		sampleEvery       = 1_000
		payloadSize       = 2048
	)

	clk := newClock()
	st := newStore(clk)
	httpStub := new(stubHTTP{code: http.StatusOK})
	wkr := newWorker(t, st, httpStub, discardAux{}, discardOutbox{}, clk, "w3")

	ctx := t.Context()
	payload := []byte(`{"pad":"` + strings.Repeat("b", payloadSize-len(`{"pad":""}`)) + `"}`)

	rss := make([]int64, 0, 1+totalJobs/sampleEvery)
	rss = append(rss, readRSS(t))

	for i := range totalJobs {
		rec := numberedRecord("w3", i+1, payload, 1)
		mustInsertRecord(t, st, rec)

		if err := wkr.Process(ctx, new(memDelivery{body: marshalJobBody(t, rec.ID)})); err != nil {
			t.Fatalf("job %d Process(): %v", i+1, err)
		}
		if (i+1)%sampleEvery == 0 {
			runtime.GC()
			rss = append(rss, readRSS(t))
		}
	}

	final := rss[len(rss)-1]
	t.Logf("w3 rss_kib=%v final_kib=%d budget_kib=%d jobs=%d posts=%d",
		rss, final, maxRSSBudgetKiB, totalJobs, httpStub.n.Load())

	if httpStub.n.Load() != totalJobs {
		t.Fatalf("posts = %d, want %d", httpStub.n.Load(), totalJobs)
	}
	if final >= maxRSSBudgetKiB {
		t.Fatalf("final VmRSS %d KiB >= 80%% budget %d KiB (AT-BENCH-02)", final, maxRSSBudgetKiB)
	}
}

func readRSS(t *testing.T) int64 {
	t.Helper()

	raw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatalf("read /proc/self/status: %v", err)
	}

	for line := range strings.SplitSeq(string(raw), "\n") {
		rest, ok := strings.CutPrefix(line, "VmRSS:")
		if !ok {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			t.Fatalf("malformed VmRSS line %q", line)
		}
		kib, errP := strconv.ParseInt(fields[0], 10, 64)
		if errP != nil {
			t.Fatalf("parse VmRSS %q: %v", fields[0], errP)
		}

		return kib
	}

	t.Fatal("VmRSS missing from /proc/self/status")

	return 0
}
