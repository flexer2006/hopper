package httpapi

import (
	"io"
	"net/http"
	"time"

	"go.uber.org/zap"
)

type LRUState struct {
	HasA, HasB, HasC bool
}

func LimiterCapAllows(now func() time.Time) int {
	rl := newShardedLimiter(100, 1, 1, 2, now)
	rl.allow("a")
	rl.allow("b")
	rl.allow("c")

	return len(rl.shards[0].items)
}

func LimiterIdleEvicts(now func() time.Time, advance func(time.Duration)) int {
	rl := newShardedLimiter(100, 1, 1, 2, now)
	rl.allow("old")
	rl.allow("held")
	advance(rateIdleTTL)
	rl.allow("new")

	shard := &rl.shards[0]
	shard.mu.Lock()
	defer shard.mu.Unlock()

	_, old := shard.items["old"]
	_, fresh := shard.items["new"]
	if old || !fresh {
		return -1
	}

	return len(shard.items)
}

func LimiterLRUEvicts(now func() time.Time) LRUState {
	rl := newShardedLimiter(100, 1, 1, 2, now)
	rl.allow("a")
	rl.allow("b")
	rl.allow("a")
	rl.allow("c")

	shard := &rl.shards[0]
	shard.mu.Lock()
	defer shard.mu.Unlock()

	_, hasA := shard.items["a"]
	_, hasB := shard.items["b"]
	_, hasC := shard.items["c"]

	return LRUState{HasA: hasA, HasB: hasB, HasC: hasC}
}

func ClientIPForTest(r *http.Request, hops int) string { return clientIP(r, hops) }

func ReadCapped(body io.Reader, limit int, contentLength int64) ([]byte, error) {
	return readCapped(body, limit, contentLength)
}

func JSONTooDeep(raw []byte, maxDepth int) bool { return jsonTooDeep(raw, maxDepth) }

func XFFHeader(header http.Header) string { return xffHeader(header) }

func XFFHop(header string, hops int) string { return xffHop(header, hops) }

func RecovererForTest() http.Handler { return RecovererWithLog(nil) }

func RecovererWithLog(log *zap.Logger) http.Handler {
	return RecovererWithPanic(log, "test")
}

func RecovererWithPanic(log *zap.Logger, val any) http.Handler {
	h := new(Handler)
	if log == nil {
		log = zap.NewNop()
	}

	h.log = log

	return h.recoverer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		panic(val)
	}))
}
