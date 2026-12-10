package persist_test

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strings"
	"testing"
	"time"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/testutil"
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
)

const (
	workerID   = "w1"
	linkTarget = "https://example.invalid/webhook"
)

var (
	payload = []byte(`{"pad":"` + strings.Repeat("a", 503) + `"}`)
	timing  = 30 * time.Second
)

func benchmarkRecordTemplate() enqueue.Record {
	record := testRecord("", "", 1)
	record.Payload = payload
	record.Target = linkTarget

	return record
}

func setBenchmarkRecordIdentity(record *enqueue.Record, i int) {
	record.ID = fmt.Sprintf("%024x", i)
	record.ProducerKey = fmt.Sprintf("k-%d", i)
	record.RequestHash = fmt.Sprintf("%064x", i)
}

func BenchmarkInsert(b *testing.B) {
	st := persistmem.New(testutil.BaseTime, timing)

	ctx := b.Context()
	b.ReportAllocs()

	recordTemplate := benchmarkRecordTemplate()

	i := 0
	for b.Loop() {
		i++

		record := recordTemplate
		setBenchmarkRecordIdentity(&record, i)

		err := st.Insert(ctx, record)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkInsertThenClaim(b *testing.B) {
	st := persistmem.New(testutil.BaseTime, timing)

	ctx := b.Context()
	b.ReportAllocs()

	recordTemplate := benchmarkRecordTemplate()

	i := 0
	for b.Loop() {
		i++

		record := recordTemplate
		setBenchmarkRecordIdentity(&record, i)

		err := st.Insert(ctx, record)
		if err != nil {
			b.Fatal(err)
		}

		_, err = st.Claim(ctx, deliver.ClaimIn{
			ID:       record.ID,
			WorkerID: workerID,
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestDumpPersistProfiles(t *testing.T) {
	t.Parallel()

	if os.Getenv("HOPPER_PPROF") != "1" {
		t.Skip("HOPPER_PPROF not set")
	}

	dir := os.Getenv("HOPPER_PPROF_DIR")
	if dir == "" {
		t.Fatal("HOPPER_PPROF_DIR required")
	}

	st := persistmem.New(testutil.BaseTime, timing)

	ctx := t.Context()

	const n = 256

	recordTemplate := benchmarkRecordTemplate()

	for i := range n {
		record := recordTemplate
		setBenchmarkRecordIdentity(&record, i+1)

		err := st.Insert(ctx, record)
		if err != nil {
			t.Fatal(err)
		}

		_, err = st.Claim(ctx, deliver.ClaimIn{
			ID:       record.ID,
			WorkerID: workerID,
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	writeLookup(t, dir, "goroutine-before-gc.pprof", "goroutine")
	writeLookup(t, dir, "goroutineleak.pprof", "goroutineleak")
	writeLookup(t, dir, "heap-before-gc.pprof", "heap")
	runtime.GC()
	writeLookup(t, dir, "heap-after-gc.pprof", "heap")
	writeLookup(t, dir, "allocs.pprof", "allocs")
}

func writeLookup(t *testing.T, dir, name, kind string) {
	t.Helper()

	prof := pprof.Lookup(kind)
	if prof == nil {
		t.Fatalf("pprof profile %q missing", kind)
	}

	if filepath.Base(name) != name || strings.Contains(name, "..") {
		t.Fatalf("invalid profile name %q", name)
	}

	path := filepath.Join(dir, name)
	file, err := os.Create(path) //nolint:gosec // G703: name is a fixed basename; dir is operator HOPPER_PPROF_DIR.
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		closeErr := file.Close()
		if closeErr != nil {
			t.Errorf("close %s: %v", name, closeErr)
		}
	}()

	err = prof.WriteTo(file, 0)
	if err != nil {
		t.Fatal(err)
	}
}
