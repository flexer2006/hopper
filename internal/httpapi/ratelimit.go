package httpapi

import (
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"time"
)

type limiter struct {
	now    func() time.Time
	shards []rateShard
	rpm    int
	burst  int
}

type rateShard struct {
	items map[string]*bucket
	root  bucket
	cap   int
	mu    sync.Mutex
}

type bucket struct {
	last     time.Time
	lastSeen time.Time
	prev     *bucket
	next     *bucket
	key      string
	tokens   float64
}

const (
	defaultRateRPM     = 100
	defaultRateBurst   = 20
	rateMaxKeys        = 4096
	rateShards         = 64
	rateShardCap       = rateMaxKeys / rateShards
	rateIdleTTL        = 10 * time.Minute
	secondsPerMinute   = 60
	ipv6RatePrefixBits = 64
	fnvOffset32        = 2166136261
	fnvPrime32         = 16777619
)

func newLimiter(rpm, burst int, now func() time.Time) *limiter {
	return newShardedLimiter(rpm, burst, rateShards, rateShardCap, now)
}

func newShardedLimiter(rpm, burst, shardCount, shardCap int, now func() time.Time) *limiter {
	if shardCount < 1 {
		shardCount = 1
	}

	if shardCap < 1 {
		shardCap = 1
	}

	shards := make([]rateShard, shardCount)
	for idx := range shards {
		shard := &shards[idx]
		shard.items = make(map[string]*bucket)
		shard.cap = shardCap
		shard.root.next = &shard.root
		shard.root.prev = &shard.root
	}

	return new(limiter{
		now:    now,
		shards: shards,
		rpm:    rpm,
		burst:  burst,
	})
}

func (h *Handler) rateLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := clientIP(r, h.xffHops)
		if !h.limit.allow(key) {
			writeErr(w, http.StatusTooManyRequests, "rate limited", codeRateLimited)

			return
		}

		next.ServeHTTP(w, r)
	})
}

func (rl *limiter) allow(key string) bool {
	shard := &rl.shards[shardIndex(key, len(rl.shards))]
	shard.mu.Lock()
	defer shard.mu.Unlock()

	now := rl.now()

	item, ok := shard.items[key]
	if ok {
		shard.moveToFront(item)
	} else {
		shard.evict(now)

		item = new(bucket{
			prev:     nil,
			next:     nil,
			last:     now,
			lastSeen: now,
			key:      key,
			tokens:   float64(rl.burst),
		})
		shard.items[key] = item
		shard.pushFront(item)
	}

	elapsed := now.Sub(item.last).Seconds()
	if elapsed > 0 {
		item.tokens += elapsed * (float64(rl.rpm) / secondsPerMinute)
		if item.tokens > float64(rl.burst) {
			item.tokens = float64(rl.burst)
		}

		item.last = now
	}

	item.lastSeen = now
	if item.tokens < 1 {
		return false
	}

	item.tokens--

	return true
}

func (s *rateShard) evict(now time.Time) {
	if len(s.items) < s.cap {
		return
	}

	for s.root.prev != &s.root && now.Sub(s.root.prev.lastSeen) >= rateIdleTTL {
		tail := s.root.prev
		s.unlink(tail)
		delete(s.items, tail.key)
	}

	if len(s.items) >= s.cap && s.root.prev != &s.root {
		tail := s.root.prev
		s.unlink(tail)
		delete(s.items, tail.key)
	}
}

func (s *rateShard) pushFront(node *bucket) {
	node.prev = &s.root
	node.next = s.root.next
	s.root.next.prev = node
	s.root.next = node
}

func (s *rateShard) unlink(node *bucket) {
	node.prev.next = node.next
	node.next.prev = node.prev
	node.prev = nil
	node.next = nil
}

func (s *rateShard) moveToFront(node *bucket) {
	if s.root.next == node {
		return
	}

	s.unlink(node)
	s.pushFront(node)
}

func shardIndex(key string, count int) int {
	var hash uint32 = fnvOffset32
	for idx := range len(key) {
		hash ^= uint32(key[idx])
		hash *= fnvPrime32
	}

	return int(hash) % count
}

func clientIP(r *http.Request, hops int) string {
	if hops > 0 {
		if ip := xffHop(xffHeader(r.Header), hops); ip != "" {
			return ip
		}
	}

	host := r.RemoteAddr

	splitHost, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil {
		host = splitHost
	}

	addr, err := netip.ParseAddr(host)
	if err != nil {
		return host
	}

	return normalizeRateKey(addr.WithZone(""))
}

func normalizeRateKey(addr netip.Addr) string {
	addr = addr.Unmap()
	if addr.Is6() {
		return netip.PrefixFrom(addr, ipv6RatePrefixBits).Masked().String()
	}

	return addr.String()
}

func xffHeader(header http.Header) string {
	vals := header.Values("X-Forwarded-For")
	switch len(vals) {
	case 0:
		return ""

	case 1:
		return strings.TrimSpace(vals[0])

	default:
		var buf strings.Builder

		for _, raw := range vals {
			val := strings.TrimSpace(raw)
			if val == "" {
				continue
			}

			if buf.Len() > 0 {
				buf.WriteString(", ")
			}

			buf.WriteString(val)
		}

		return buf.String()
	}
}

func xffHop(header string, hops int) string {
	if header == "" || hops < 1 {
		return ""
	}

	rem := header
	seen := 0

	for rem != "" {
		before, after, found := strings.CutLast(rem, ",")
		seg := strings.TrimSpace(after)
		rem = before

		if !found {
			seg = strings.TrimSpace(before)
			rem = ""
		}

		if seg == "" {
			continue
		}

		seen++
		if seen == hops {
			addr, err := netip.ParseAddr(seg)
			if err != nil {
				return ""
			}
			if addr.Zone() != "" {
				return ""
			}

			return normalizeRateKey(addr)
		}
	}

	return ""
}
