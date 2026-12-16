package enqueue_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/flexer2006/hopper/internal/domain"
	"github.com/flexer2006/hopper/internal/enqueue"
	"github.com/flexer2006/hopper/internal/testutil/persistmem"
)

func BenchmarkEnqueueMemory(b *testing.B) {
	st := persistmem.New(func() time.Time {
		return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}, time.Second)
	svc := enqueue.NewService(st, stubPub{})

	payload := []byte(`{"pad":"` + strings.Repeat("a", 503) + `"}`)

	ctx := b.Context()
	b.ReportAllocs()

	i := 0
	for b.Loop() {
		i++
		_, err := svc.Enqueue(ctx, enqueue.Record{
			Payload:     payload,
			ID:          fmt.Sprintf("%024x", i),
			Target:      "https://example.invalid/webhook",
			ProducerKey: fmt.Sprintf("k-%d", i),
			RequestHash: fmt.Sprintf("%064x", i),
			Type:        domain.TypeHTTPPost,
			MaxAttempts: 1,
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}
